# OTel Telemetry UI (Sub-project 3b) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the UI over the telemetry read side from plan 3a (`2026-12-05-otel-telemetry-read-side.md`):
- one shared, URL-synced time window;
- `lightweight-charts` `/metrics` charts with wheel zoom, drag pan, a linked range and a shared crosshair, live pinning and lazy chunk loading;
- a trace list and trace waterfall;
- history lists filtered to the window and linked to traces;
- a telemetry flow map, live from SSE or aggregated for a past window;
- a telemetry-unavailable banner.

**Architecture:**
- **Shared window.** `timeWindowStore` (TanStack Store) holds `{live, from, to, spanMs}`. `TimeWindowUrlSync`, mounted once in the root route, syncs it with `?from=…&to=…` through the router history. Every telemetry view reads it with `useTimeWindow()`.
- **Data access.** All telemetry calls go through `src/api/telemetry.ts`, whose types mirror 3a's DTOs field for field. Every call updates `telemetryStatusStore`, which drives the banner.
- **Charts.**
  - `chooseStep` picks the step from the visible span and the chart width.
  - `chunksFor` lists the fixed-size chunks to load, each 500 points of the step, plus the neighbour chunk near an edge.
  - `useSeriesChunks` caches each chunk under the TanStack Query key `['telemetry','series', seriesId, step, chunkStart]`; `seriesId` includes the series' `agg`, so two aggs of one metric never share a cache entry.
  - A series' optional `agg` (`sum`, `avg` or `max`; default avg) says how a gauge combines several matching server series (nodes, partitions). Totals such as consumer lag and write-channel depth use `sum`, latencies use `avg`; the server ignores `agg` for counters and histograms, so those charts declare none.
  - A page-level `MetricsStreamProvider` holds **one** multiplexed SSE connection to `/metrics/stream` for every chart. Each chart's `useLiveSeries`:
    - registers its `<name>|<tags>|<step>[|<agg>]` key with the provider;
    - receives the `bucket` events tagged with that key and applies them with `series.update()`;
    - refetches its gap on a reconnect, and whenever the key set changes, since that reopens the connection.
  - A pure `ChartSyncGroup` links the visible range and crosshair across charts. Each `MetricChart` adapts lightweight-charts to it through the logical range: the data is a regular grid, because gaps are whitespace points.
- **Flow map.** `useTelemetryFlow` reads `/flow/stream` when the window is live and `GET /flow` for a past window. `buildFlowElements` lays out instance → topic → table columns for React Flow and reuses the existing particle edge.

**Tech Stack:** React 19, TypeScript 6, Vite 8, TanStack Router / Query / Store (0.11), `lightweight-charts` 5.3.0, `@xyflow/react` 12, Vitest 5 with jsdom and Testing Library, `@playwright/test` 1.65.2, pnpm.

## Global Constraints

- **Spec:** `docs/superpowers/specs/2026-12-03-otel-telemetry-design.md`, sections "Time navigation (UI)" and "Live push", the Testing row "UI", and Rollout item 3. The API contract is plan 3a, Task 6, plus `docs/openapi.json` after 3a, Task 8. **3a must be merged first.**
- **Old paths remain alongside.**
  - The old Prometheus-text `/metrics` page moves to `/metrics/prometheus` and stays reachable from the new page.
  - The old flow map (`ClusterFlowMapObjects`, fed by `/v1/instances/live-metrics`) stays as the default Cluster tab, and the telemetry flow map is a new tab.
  - The Prometheus endpoint and the history endpoints are untouched; their removal is sub-project 5.
- **Charts:**
  - TradingView `lightweight-charts` **5.3.0** (`pnpm view lightweight-charts version` printed `5.3.0`). Docs: ctx7 `/tradingview/lightweight-charts` (v5.2.0 docs).
  - Every API used here was checked against the 5.3.0 `dist/typings.d.ts`:
    - `createChart`, `chart.addSeries(LineSeries, …)` (v5; no `addLineSeries`);
    - `ColorType`, `CrosshairMode` and `LineStyle` enums;
    - `layout.attributionLogo`, `autoSize`;
    - `handleScale.{mouseWheel,pinch,axisPressedMouseMove}`, `handleScroll.{mouseWheel,pressedMouseMove,horzTouchDrag,vertTouchDrag}`;
    - `timeScale.{timeVisible,secondsVisible,rightOffset,shiftVisibleRangeOnNewBar}`;
    - `timeScale().getVisibleLogicalRange/setVisibleLogicalRange/subscribeVisibleLogicalRangeChange/unsubscribeVisibleLogicalRangeChange/scrollToRealTime`;
    - `subscribeCrosshairMove`, `setCrosshairPosition(price, time, series)`, `clearCrosshairPosition`;
    - `series.setData`, `series.update(bar, historicalUpdate?)`;
    - `priceFormat: {type:'custom', formatter, minMove}`, `chart.remove()`.
  - `UTCTimestamp` is in **seconds**. Whitespace points (`{time}`) draw gaps; values are never `null`.
  - **The attribution logo stays on** (`attributionLogo: true`).
  - Recharts stays for every non-telemetry chart.
- **Time window:**
  - The store holds `{live, from, to, spanMs}` in epoch ms.
  - The URL holds `?from=<ISO>&to=<ISO>`; no params means live, default span 1 h.
  - A span is clamped between 5 min and **90 days** (metrics retention).
- **Steps:**
  - The ladder is `10s, 30s, 1m, 5m, 15m, 1h, 6h, 1d`, at about one point per 2 px of chart width, rounded up.
  - The server enforces a minimum step of 10 s and at most 2000 points, with **400, not a clamp** (3a decision). Every request here stays inside those limits: a chunk is 500 points.
- **Chunks:**
  - A chunk is `500 × step` seconds, aligned to multiples of its width since the epoch.
  - The cache key is `['telemetry','series', seriesId, step, chunkStart]`, so a zoom that changes the step uses new keys, and `seriesId` contains the agg (`name|tags|agg` when set and not avg), so a different agg uses new keys too.
  - Chunks older than now − 90 days, or in the future, are never requested.
- **Live:**
  - The right edge is pinned to now, and pushed buckets go through `series.update()` without touching the zoom.
  - Scrolling back unpins the window; the "Live" button pins it again (`scrollToRealTime`).
  - Scrolling forward to the edge does not re-pin.
  - On SSE reconnect or an `available` event, the gap is refetched with `GET /metrics/series`. `Last-Event-ID` is not used.
- **One metrics stream per page:**
  - `/metrics` opens a single `GET /v1/telemetry/metrics/stream?series=…&series=…` connection, through `MetricsStreamProvider`.
  - Each chart registers its key `<name>|<tags>|<step>` or `<name>|<tags>|<step>|<agg>` (`encodeSeriesKey`; the agg part is added only when set and not `avg`), and `bucket` events are routed by their `series` field.
  - When the key set changes (a chart is added or removed, a zoom changes the step, or the topic filter changes), the provider reconnects with the new set after a 300 ms debounce and refetches the gaps with GET.
  - At most 32 keys per connection (the server's cap). The page renders the full `CHARTS` list.
- **Errors:** a 503 with `errorCode: "ERR_UPSTREAM_UNAVAILABLE"` becomes `TelemetryUnavailableError` and shows the banner. Any other non-2xx is a plain `Error` shown with `ErrorMessage`.
- **Repo rules:**
  - UI uses **pnpm only**, never npm.
  - TanStack Store follows the existing `appStore.ts` pattern (`new Store`, `setState(updater)`, `subscribe(...).unsubscribe()`).
  - TS is strict, with `noUnusedLocals`, `noUnusedParameters` and `verbatimModuleSyntax`: use `import type` for types.
  - Vitest tests that need a DOM start with `// @vitest-environment jsdom`.
- **Tests:** Vitest for the store, URL sync, steps, chunk keys, chart sync, and the series, flow and trace hooks, all with a mocked API and a fake `EventSource`. Playwright smoke test (`ui/e2e/*.e2e.ts`, which Vitest does not pick up): wheel zoom changes the step, panning loads the adjacent chunk, Live re-pins, and the unavailable banner shows.
- **Commits:** every commit message ends with exactly these two lines:
  ```
  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4
  ```
  - Never commit `claude-session.txt` or `claude_session.txt`; stage files by explicit path only.
  - Do not push.
- **Commands** run from `ui/`: `pnpm exec vitest run <files>`, `pnpm build` (also regenerates `src/routeTree.gen.ts`), and `pnpm exec playwright test`.

---

## File Structure

```
ui/package.json, ui/pnpm-lock.yaml        (modify: lightweight-charts, @playwright/test, "e2e" script)
ui/.gitignore                             (modify: Playwright output dirs)
ui/playwright.config.ts                   (create)
ui/e2e/telemetry-metrics.e2e.ts           (create: Playwright smoke)
ui/src/api/client.ts                      (modify: export API_V1_BASE)
ui/src/api/telemetry.ts (+ .test.ts)      types mirroring 3a DTOs, fetchers, stream URLs, TelemetryUnavailableError
ui/src/stores/telemetryStatus.ts          available/unavailable store + hook
ui/src/stores/timeWindow.ts (+ .test.ts)  shared window store, URL (de)serialisation, span helpers
ui/src/components/TimeWindowUrlSync.tsx (+ .test.tsx)  store ⇄ URL, mounted in __root
ui/src/components/TimeWindowBar.tsx       window label, span presets, Live button
ui/src/components/TelemetryUnavailableBanner.tsx
ui/src/lib/telemetryStep.ts (+ .test.ts)  chooseStep, chunk math, cache keys, merge, formatStep
ui/src/lib/chartSync.ts (+ .test.ts)      ChartSyncGroup (linked range + crosshair), pure
ui/src/lib/traceLayout.ts (+ .test.ts)    flattenTrace, formatDuration
ui/src/lib/flowLayout.ts (+ .test.ts)     buildFlowElements, formatRate
ui/src/test/fakeEventSource.ts            EventSource fake for hook tests
ui/src/hooks/useTelemetryStream.ts (+ .test.tsx)  EventSource with reconnect + unavailable/available
ui/src/hooks/useSeriesChunks.ts           chunk queries → merged buckets
ui/src/lib/seriesStream.ts (+ .test.ts)   SeriesStreamRegistry: key registrations, bucket routing, gap-refetch fan-out
ui/src/hooks/useMetricsStream.tsx         MetricsStreamProvider: one multiplexed EventSource per page
ui/src/hooks/useLiveSeries.ts             registers a chart's key with the provider + gap refetch
ui/src/hooks/useSeries.test.tsx           tests for both series hooks
ui/src/hooks/useTelemetryFlow.ts (+ .test.tsx)
ui/src/hooks/useTraces.ts (+ .test.tsx)   useTrace, useTraceList
ui/src/hooks/useWindowedHistory.ts (+ .test.ts)
ui/src/hooks/useElementWidth.ts
ui/src/components/telemetry/MetricChart.tsx
ui/src/components/telemetry/TraceWaterfall.tsx
ui/src/components/telemetry/TraceLinkCell.tsx
ui/src/components/telemetry/TelemetryFlowMap.tsx
ui/src/routes/__root.tsx                  (modify: mount TimeWindowUrlSync)
ui/src/routes/metrics/index.tsx           (replace: telemetry charts)
ui/src/routes/metrics/prometheus.tsx      (moved from metrics/index.tsx; route /metrics/prometheus)
ui/src/routes/traces/index.tsx            trace list in window
ui/src/routes/traces/$traceId.tsx         trace waterfall
ui/src/routes/cluster/index.tsx           (modify: "Telemetry Flow" tab)
ui/src/routes/compaction|retention|reconciliation/index.tsx  (modify: history in window + trace links)
ui/src/components/Layout.tsx              (modify: Traces nav link, g x)
ui/src/routeTree.gen.ts                   (regenerated by pnpm build)
```

**Contract with 3a** (must match `docs/openapi.json` exactly):

| Endpoint | TS type |
|---|---|
| `GET /v1/telemetry/metrics/series?name&tags&from&to&step[&agg]` | `MetricSeries {name, tags, kind: 'COUNTER'\|'GAUGE'\|'HISTOGRAM'\|null, unit, stepSeconds, from, to, buckets: SeriesBucket[]}` |
| | `SeriesBucket {t, value, min, max}` |
| `GET /v1/telemetry/traces?from&to&name&limit` | `TraceSummary[] {traceId, name, instanceId, status, startTime, durationNanos, runId}` |
| `GET /v1/telemetry/traces/{traceId}` | `TraceView {traceId, startTime, durationNanos, spanCount, truncated, roots: SpanNode[]}` |
| | `SpanNode {spanId, parentSpanId, name, instanceId, kind, status, statusMessage, startTime, startOffsetNanos, durationNanos, attributes, events, children}` |
| `GET /v1/telemetry/flow?from&to` | `FlowGraph {from, to, nodes: FlowNode[], edges: FlowEdge[]}` |
| | `FlowNode {id, kind: 'instance'\|'topic'\|'table', label}` |
| | `FlowEdge {id, source, target, recordsPerSec}` |
| SSE `/v1/telemetry/metrics/stream?series=<name>\|<tags>\|<step>[\|<agg>]` (repeated 1–32×) | `event: bucket` (`SeriesBucketEvent` = `SeriesBucket` + `series`, the key verbatim), connection-wide `unavailable` (`{detail}`) and `available` (`{}`) |
| SSE `/v1/telemetry/flow/stream` | `event: flow` (FlowGraph), `unavailable`, `available` |

The other wire details:
- `tags` is `key=value,key2=value2`.
- A stream key is `<name>|<tags>|<step>` or `<name>|<tags>|<step>|<agg>`, e.g. `joxette.consumer.lag||10|sum`; it is URL-encoded as a query value. `agg` is `sum`, `avg` (the default, so omitted) or `max`; it matters for gauges only (combining several matching series) and is accepted but ignored for counters and histograms. The server rejects any other value, and any other number of `|` parts, with 400.
- Times are ISO-8601, and `step` is in seconds.

---

### Task 1: Telemetry API client, status store and unavailable banner

**Files:**
- Modify: `ui/src/api/client.ts`
- Create: `ui/src/api/telemetry.ts`, `ui/src/stores/telemetryStatus.ts`, `ui/src/components/TelemetryUnavailableBanner.tsx`
- Test: `ui/src/api/telemetry.test.ts`

**Interfaces:**
- Consumes: the 3a HTTP contract (table above).
- Produces:
  - `export const API_V1_BASE` from `client.ts`.
  - From `telemetry.ts`: the types `MetricKind`, `SeriesBucket`, `MetricSeries`, `SpanStatus`, `SpanNode`, `TraceView`, `TraceSummary`, `FlowNodeKind`, `FlowNode`, `FlowEdge`, `FlowGraph` `SeriesBucketEvent` (`SeriesBucket` + `series`) and `SeriesSpec {name, tags, agg?}` and `SeriesAgg`; the class `TelemetryUnavailableError`; `encodeTags(tags)`, `seriesId(spec)`, `encodeSeriesKey(spec, stepSeconds)` and `MAX_STREAM_SERIES = 32`.
  - `telemetryApi.series(spec, fromMs, toMs, stepSeconds)`, `.traces(fromMs, toMs, name?, limit=200)`, `.trace(traceId)`, `.flow(fromMs, toMs)`, `.metricsStreamUrl(seriesKeys)` (repeats `series`), `.flowStreamUrl()`.
  - `telemetryStatusStore`, `markTelemetryUnavailable(detail)`, `markTelemetryAvailable()`, `useTelemetryStatus()`.
  - `<TelemetryUnavailableBanner />` (`role="alert"`, `data-testid="telemetry-unavailable"`).

- [ ] **Step 1: Write the failing test.** `ui/src/api/telemetry.test.ts`:
```ts
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import { telemetryApi, encodeTags, encodeSeriesKey, seriesId, TelemetryUnavailableError } from './telemetry'
import { telemetryStatusStore } from '../stores/telemetryStatus'

function jsonResponse(status: number, body: unknown, contentType = 'application/json'): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': contentType } })
}

const unavailable = {
  type: 'https://joxette.dev/problems/upstream-unavailable', title: 'Upstream Unavailable', status: 503,
  detail: 'Telemetry unavailable: connection refused', errorCode: 'ERR_UPSTREAM_UNAVAILABLE',
}

describe('telemetry api', () => {
  const originalFetch = globalThis.fetch
  beforeEach(() => { telemetryStatusStore.setState(() => ({ available: true, detail: null })) })
  afterEach(() => { globalThis.fetch = originalFetch })

  it('encodes tags sorted by key and derives a stable series id', () => {
    expect(encodeTags({ topic: 'orders', instance: 'h:1' })).toBe('instance=h:1,topic=orders')
    expect(seriesId({ name: 'joxette.messages.written', tags: {} })).toBe('joxette.messages.written')
    expect(seriesId({ name: 'm', tags: { topic: 'orders' } })).toBe('m|topic=orders')
    expect(seriesId({ name: 'm', tags: {}, agg: 'avg' })).toBe('m')
    expect(seriesId({ name: 'm', tags: {}, agg: 'sum' })).toBe('m||sum')
    expect(seriesId({ name: 'm', tags: { topic: 'orders' }, agg: 'max' })).toBe('m|topic=orders|max')
  })

  it('requests a series with ISO times and the step in seconds', async () => {
    const fetchMock = vi.fn().mockResolvedValue(jsonResponse(200, { buckets: [] }))
    globalThis.fetch = fetchMock as unknown as typeof fetch

    await telemetryApi.series({ name: 'joxette.messages.written', tags: { topic: 'orders' } },
      Date.UTC(2026, 11, 5, 10), Date.UTC(2026, 11, 5, 11), 30)

    const u = new URL(fetchMock.mock.calls[0][0] as string)
    expect(u.pathname).toBe('/v1/telemetry/metrics/series')
    expect(u.searchParams.get('name')).toBe('joxette.messages.written')
    expect(u.searchParams.get('tags')).toBe('topic=orders')
    expect(u.searchParams.get('from')).toBe('2026-12-05T10:00:00.000Z')
    expect(u.searchParams.get('to')).toBe('2026-12-05T11:00:00.000Z')
    expect(u.searchParams.get('step')).toBe('30')
    expect(u.searchParams.has('agg')).toBe(false)
  })

  it('passes agg on the series request when the spec has one', async () => {
    const fetchMock = vi.fn().mockResolvedValue(jsonResponse(200, { buckets: [] }))
    globalThis.fetch = fetchMock as unknown as typeof fetch

    await telemetryApi.series({ name: 'joxette.consumer.lag', tags: {}, agg: 'sum' }, 0, 60_000, 10)

    expect(new URL(fetchMock.mock.calls[0][0] as string).searchParams.get('agg')).toBe('sum')
  })

  it('encodes stream keys and repeats the series parameter on one stream URL', () => {
    expect(encodeSeriesKey({ name: 'joxette.consumer.lag', tags: {} }, 10)).toBe('joxette.consumer.lag||10')
    expect(encodeSeriesKey({ name: 'm', tags: { topic: 'orders', instance: 'h:1' } }, 30)).toBe('m|instance=h:1,topic=orders|30')
    expect(encodeSeriesKey({ name: 'joxette.consumer.lag', tags: {}, agg: 'sum' }, 10)).toBe('joxette.consumer.lag||10|sum')
    expect(encodeSeriesKey({ name: 'm', tags: { topic: 'orders' }, agg: 'max' }, 30)).toBe('m|topic=orders|30|max')
    expect(encodeSeriesKey({ name: 'joxette.write', tags: {}, agg: 'avg' }, 10)).toBe('joxette.write||10')

    const u = new URL(telemetryApi.metricsStreamUrl(['m|topic=orders|10', 'joxette.consumer.lag||10']))
    expect(u.pathname).toBe('/v1/telemetry/metrics/stream')
    expect(u.searchParams.getAll('series')).toEqual(['m|topic=orders|10', 'joxette.consumer.lag||10'])
    expect(telemetryApi.flowStreamUrl()).toMatch(/\/v1\/telemetry\/flow\/stream$/)
  })

  it('maps 503 ERR_UPSTREAM_UNAVAILABLE to TelemetryUnavailableError and marks telemetry unavailable', async () => {
    globalThis.fetch = vi.fn().mockResolvedValue(jsonResponse(503, unavailable, 'application/problem+json')) as unknown as typeof fetch

    await expect(telemetryApi.flow(0, 60_000)).rejects.toBeInstanceOf(TelemetryUnavailableError)
    expect(telemetryStatusStore.state).toEqual({ available: false, detail: 'Telemetry unavailable: connection refused' })
  })

  it('marks telemetry available again after a successful call', async () => {
    telemetryStatusStore.setState(() => ({ available: false, detail: 'x' }))
    globalThis.fetch = vi.fn().mockResolvedValue(jsonResponse(200, [])) as unknown as typeof fetch

    await telemetryApi.traces(0, 60_000)
    expect(telemetryStatusStore.state.available).toBe(true)
  })

  it('keeps other errors as plain errors', async () => {
    globalThis.fetch = vi.fn().mockResolvedValue(jsonResponse(400, { status: 400, errorCode: 'ERR_VALIDATION', detail: "Invalid value for 'step'" })) as unknown as typeof fetch

    const err = await telemetryApi.series({ name: 'm', tags: {} }, 0, 1000, 5).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(Error)
    expect(err).not.toBeInstanceOf(TelemetryUnavailableError)
    expect((err as Error).message).toContain("Invalid value for 'step'")
    expect(telemetryStatusStore.state.available).toBe(true)
  })
})
```

- [ ] **Step 2: Run it and see it fail.**
Run: `cd ui && pnpm exec vitest run src/api/telemetry.test.ts`
Expected: FAIL: `Failed to resolve import "./telemetry"`.

- [ ] **Step 3: Implement.**

In `ui/src/api/client.ts`, change
```ts
const API_V1_BASE = `${API_BASE}/v1`
```
to
```ts
export const API_V1_BASE = `${API_BASE}/v1`
```

`ui/src/stores/telemetryStatus.ts`:
```ts
import { Store } from '@tanstack/store'
import { useEffect, useState } from 'react'

/** Whether the telemetry lake answered the last telemetry call or stream event. */
export interface TelemetryStatus {
  available: boolean
  detail: string | null
}

export const telemetryStatusStore = new Store<TelemetryStatus>({ available: true, detail: null })

export function markTelemetryUnavailable(detail: string): void {
  const s = telemetryStatusStore.state
  if (!s.available && s.detail === detail) return
  telemetryStatusStore.setState(() => ({ available: false, detail }))
}

export function markTelemetryAvailable(): void {
  if (telemetryStatusStore.state.available) return
  telemetryStatusStore.setState(() => ({ available: true, detail: null }))
}

export function useTelemetryStatus(): TelemetryStatus {
  const [state, setState] = useState<TelemetryStatus>(telemetryStatusStore.state)
  useEffect(() => {
    const sub = telemetryStatusStore.subscribe(() => setState(telemetryStatusStore.state))
    return () => sub.unsubscribe()
  }, [])
  return state
}
```

`ui/src/api/telemetry.ts`:
```ts
import { API_V1_BASE } from './client'
import { markTelemetryAvailable, markTelemetryUnavailable } from '../stores/telemetryStatus'

// ---- Types: mirror com.joxette.telemetry.read DTOs (see docs/openapi.json) ----

export type MetricKind = 'COUNTER' | 'GAUGE' | 'HISTOGRAM'

/** One bucket. value null = no data: drawn as a gap, never as 0. */
export interface SeriesBucket {
  t: string
  value: number | null
  min: number | null
  max: number | null
}

/** A pushed bucket on the multiplexed metrics stream; `series` is the key exactly as sent in the URL. */
export interface SeriesBucketEvent extends SeriesBucket {
  series: string
}

export interface MetricSeries {
  name: string
  tags: Record<string, string>
  kind: MetricKind | null
  unit: string | null
  stepSeconds: number
  from: string
  to: string
  buckets: SeriesBucket[]
}

export type SpanStatus = 'UNSET' | 'OK' | 'ERROR'

export interface SpanNode {
  spanId: string
  parentSpanId: string | null
  name: string
  instanceId: string | null
  kind: string
  status: SpanStatus
  statusMessage: string | null
  startTime: string
  startOffsetNanos: number
  durationNanos: number
  attributes: Record<string, unknown>
  events: Record<string, unknown>[]
  children: SpanNode[]
}

export interface TraceView {
  traceId: string
  startTime: string
  durationNanos: number
  spanCount: number
  truncated: boolean
  roots: SpanNode[]
}

export interface TraceSummary {
  traceId: string
  name: string
  instanceId: string | null
  status: SpanStatus
  startTime: string
  durationNanos: number
  runId: number | null
}

export type FlowNodeKind = 'instance' | 'topic' | 'table'

export interface FlowNode {
  id: string
  kind: FlowNodeKind
  label: string
}

export interface FlowEdge {
  id: string
  source: string
  target: string
  recordsPerSec: number | null
}

export interface FlowGraph {
  from: string
  to: string
  nodes: FlowNode[]
  edges: FlowEdge[]
}

/** How a gauge combines several matching series; the server ignores it for counters and histograms. */
export type SeriesAgg = 'sum' | 'avg' | 'max'

export interface SeriesSpec {
  name: string
  tags: Record<string, string>
  /** Absent means the server default, avg. */
  agg?: SeriesAgg
}

/** The telemetry lake is disabled or unreachable (503 ERR_UPSTREAM_UNAVAILABLE). */
export class TelemetryUnavailableError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'TelemetryUnavailableError'
  }
}

/** The server's `tags` format: key=value pairs sorted by key, comma-separated. */
export function encodeTags(tags: Record<string, string>): string {
  return Object.keys(tags).sort().map(k => `${k}=${tags[k]}`).join(',')
}

/** The agg that goes on the wire: nothing for the server default (avg). */
function wireAgg(spec: SeriesSpec): SeriesAgg | undefined {
  return spec.agg && spec.agg !== 'avg' ? spec.agg : undefined
}

/** Stable identity of a series for cache keys; includes the agg, so different aggs never share an entry. */
export function seriesId(spec: SeriesSpec): string {
  const t = encodeTags(spec.tags)
  const agg = wireAgg(spec)
  if (agg) return `${spec.name}|${t}|${agg}`
  return t ? `${spec.name}|${t}` : spec.name
}

/** Max series per metrics-stream connection (the server answers 400 above it). */
export const MAX_STREAM_SERIES = 32

/**
 * One metrics-stream subscription: `<name>|<tags>|<step>`, e.g. `joxette.consumer.lag||10`, with
 * `|<agg>` appended only when the spec has an agg other than avg: `joxette.consumer.lag||10|sum`.
 */
export function encodeSeriesKey(spec: SeriesSpec, stepSeconds: number): string {
  const base = `${spec.name}|${encodeTags(spec.tags)}|${stepSeconds}`
  const agg = wireAgg(spec)
  return agg ? `${base}|${agg}` : base
}

type Params = Record<string, string | number | undefined>

const iso = (ms: number) => new Date(ms).toISOString()

function buildUrl(path: string, params: Params): string {
  const qs = new URLSearchParams()
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== '') qs.set(k, String(v))
  }
  const q = qs.toString()
  return `${API_V1_BASE}${path}${q ? `?${q}` : ''}`
}

interface Problem {
  detail?: string
  errorCode?: string
}

async function getJson<T>(path: string, params: Params = {}): Promise<T> {
  const res = await fetch(buildUrl(path, params), { headers: { Accept: 'application/json' } })
  if (res.ok) {
    markTelemetryAvailable()
    return res.json() as Promise<T>
  }
  let problem: Problem = {}
  try {
    problem = (await res.json()) as Problem
  } catch {
    // body is not JSON
  }
  if (res.status === 503 && problem.errorCode === 'ERR_UPSTREAM_UNAVAILABLE') {
    const detail = problem.detail ?? 'Telemetry unavailable'
    markTelemetryUnavailable(detail)
    throw new TelemetryUnavailableError(detail)
  }
  throw new Error(`HTTP ${res.status}: ${problem.detail ?? res.statusText}`)
}

export const telemetryApi = {
  /** Times in epoch ms, step in seconds. */
  series: (spec: SeriesSpec, fromMs: number, toMs: number, stepSeconds: number) =>
    getJson<MetricSeries>('/telemetry/metrics/series', {
      name: spec.name,
      tags: encodeTags(spec.tags) || undefined,
      from: iso(fromMs),
      to: iso(toMs),
      step: stepSeconds,
      agg: wireAgg(spec),
    }),
  traces: (fromMs: number, toMs: number, name?: string, limit = 200) =>
    getJson<TraceSummary[]>('/telemetry/traces', { from: iso(fromMs), to: iso(toMs), name, limit }),
  trace: (traceId: string) => getJson<TraceView>(`/telemetry/traces/${encodeURIComponent(traceId)}`),
  flow: (fromMs: number, toMs: number) => getJson<FlowGraph>('/telemetry/flow', { from: iso(fromMs), to: iso(toMs) }),
  /** One multiplexed SSE connection for several series; keys come from encodeSeriesKey. */
  metricsStreamUrl: (seriesKeys: string[]) => {
    const qs = new URLSearchParams()
    seriesKeys.forEach(k => qs.append('series', k))
    return `${API_V1_BASE}/telemetry/metrics/stream?${qs.toString()}`
  },
  flowStreamUrl: () => buildUrl('/telemetry/flow/stream', {}),
}
```

`ui/src/components/TelemetryUnavailableBanner.tsx`:
```tsx
import { useTelemetryStatus } from '../stores/telemetryStatus'

/** Shown by every telemetry view while the telemetry lake is disabled or unreachable. */
export function TelemetryUnavailableBanner() {
  const { available, detail } = useTelemetryStatus()
  if (available) return null
  return (
    <div
      role="alert"
      data-testid="telemetry-unavailable"
      style={{
        background: '#fef9c3',
        border: '1px solid var(--signal-warn-ink, #A26612)',
        borderRadius: 'var(--radius-sm)',
        padding: '10px 14px',
        marginBottom: 16,
        fontSize: 'var(--type-body-sm-size)',
        color: 'var(--ink-primary)',
      }}
    >
      <strong>Telemetry unavailable.</strong>{' '}
      Charts, traces and the telemetry flow map resume automatically when the telemetry store is back.
      Recording is not affected.
      {detail && (
        <span style={{ display: 'block', marginTop: 4, fontFamily: 'var(--font-mono)', fontSize: 12, color: 'var(--ink-secondary)' }}>
          {detail}
        </span>
      )}
    </div>
  )
}
```

- [ ] **Step 4: Run it and see it pass.**
Run: `cd ui && pnpm exec vitest run src/api/telemetry.test.ts`
Expected: PASS, 6 tests.

- [ ] **Step 5: Commit.**
```bash
git add ui/src/api/client.ts ui/src/api/telemetry.ts ui/src/api/telemetry.test.ts \
  ui/src/stores/telemetryStatus.ts ui/src/components/TelemetryUnavailableBanner.tsx
git commit -m "UI: telemetry API client, status store and unavailable banner

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 2: Shared time window: store, URL sync and window bar

**Files:**
- Create: `ui/src/stores/timeWindow.ts`, `ui/src/components/TimeWindowUrlSync.tsx`, `ui/src/components/TimeWindowBar.tsx`
- Modify: `ui/src/routes/__root.tsx`
- Test: `ui/src/stores/timeWindow.test.ts`, `ui/src/components/TimeWindowUrlSync.test.tsx`

**Interfaces:**
- Produces:
  - Constants: `DEFAULT_SPAN_MS`, `MIN_SPAN_MS`, `MAX_SPAN_MS`.
  - Types: `TimeWindowState {live, from, to, spanMs}` and `ResolvedWindow {live, from, to, spanMs}` (ms; for a live window `from = now − span` and `to = now`).
  - `timeWindowStore`, `setWindow(fromMs, toMs)` (unpins), `goLive(spanMs?)` (pins), `setLiveSpan(spanMs)`, `clampSpan(ms)`, `resolveWindow(state, nowMs)`.
  - `parseWindowSearch(search)` → `{from,to} | null`; `applyWindowToSearch(search, state)` → `string`; `formatSpan(ms)`.
  - Hooks: `useTimeWindowState()` and `useTimeWindow()` → `ResolvedWindow`.
  - `<TimeWindowUrlSync />` (renders nothing).
  - `<TimeWindowBar onLive?={() => void} />`, with `data-testid="time-window-bar"` and a Live button with `data-testid="time-window-live"`.
- URL rules:
  - On first load, `from` and `to` in the URL unpin the store.
  - Afterwards, a URL change that carries `from` and `to` (back/forward, a pasted link) sets the store.
  - A navigation that drops them while the store is unpinned writes them back, so the store wins.
  - Every store change rewrites the URL with `history.replace`.

- [ ] **Step 1: Write the failing tests.**

`ui/src/stores/timeWindow.test.ts`:
```ts
import { describe, it, expect, beforeEach } from 'vitest'
import {
  DEFAULT_SPAN_MS, MAX_SPAN_MS, MIN_SPAN_MS, timeWindowStore, setWindow, goLive, setLiveSpan,
  resolveWindow, parseWindowSearch, applyWindowToSearch, formatSpan,
} from './timeWindow'

const FROM = Date.parse('2026-12-05T10:00:00.000Z')
const TO = Date.parse('2026-12-05T11:00:00.000Z')

beforeEach(() => {
  timeWindowStore.setState(() => ({ live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS }))
})

describe('time window store', () => {
  it('starts live with a one hour span', () => {
    expect(resolveWindow(timeWindowStore.state, TO)).toEqual({ live: true, from: TO - DEFAULT_SPAN_MS, to: TO, spanMs: DEFAULT_SPAN_MS })
  })

  it('setWindow unpins and goLive pins again keeping the span', () => {
    setWindow(FROM, TO)
    expect(timeWindowStore.state).toEqual({ live: false, from: FROM, to: TO, spanMs: TO - FROM })

    goLive()
    expect(timeWindowStore.state).toEqual({ live: true, from: null, to: null, spanMs: TO - FROM })
  })

  it.each([
    ['wider than 90 days', TO - 2 * MAX_SPAN_MS, TO - MAX_SPAN_MS],
    ['narrower than 5 minutes', TO - 1000, TO - MIN_SPAN_MS],
  ])('clamps a window %s', (_label, from, expectedFrom) => {
    setWindow(from, TO)
    expect(timeWindowStore.state.from).toBe(expectedFrom)
    expect(timeWindowStore.state.to).toBe(TO)
  })

  it('setLiveSpan stays live and clamps', () => {
    setLiveSpan(2 * MAX_SPAN_MS)
    expect(timeWindowStore.state).toMatchObject({ live: true, spanMs: MAX_SPAN_MS })
  })
})

describe('URL format', () => {
  it.each([
    ['?from=2026-12-05T10:00:00.000Z&to=2026-12-05T11:00:00.000Z', { from: FROM, to: TO }],
    ['?from=2026-12-05T10%3A00%3A00.000Z&to=2026-12-05T11%3A00%3A00.000Z&x=1', { from: FROM, to: TO }],
    ['', null],
    ['?from=2026-12-05T10:00:00.000Z', null],
    ['?from=nope&to=2026-12-05T11:00:00.000Z', null],
    ['?from=2026-12-05T11:00:00.000Z&to=2026-12-05T10:00:00.000Z', null],
  ])('parses %s', (search, expected) => {
    expect(parseWindowSearch(search)).toEqual(expected)
  })

  it('writes an unpinned window and keeps other params', () => {
    const out = applyWindowToSearch('?tab=map', { live: false, from: FROM, to: TO, spanMs: TO - FROM })
    const p = new URLSearchParams(out)
    expect(p.get('tab')).toBe('map')
    expect(p.get('from')).toBe('2026-12-05T10:00:00.000Z')
    expect(p.get('to')).toBe('2026-12-05T11:00:00.000Z')
  })

  it('removes the window params when live', () => {
    expect(applyWindowToSearch('?from=a&to=b&tab=map', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS })).toBe('?tab=map')
    expect(applyWindowToSearch('?from=a&to=b', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS })).toBe('')
  })

  it.each([[15 * 60_000, '15m'], [3_600_000, '1h'], [24 * 3_600_000, '24h'], [7 * 86_400_000, '7d'], [90 * 86_400_000, '90d']])(
    'formats a span of %i ms as %s', (ms, label) => {
      expect(formatSpan(ms)).toBe(label)
    })
})
```

`ui/src/components/TimeWindowUrlSync.test.tsx`:
```tsx
// @vitest-environment jsdom
import { describe, it, expect, beforeEach } from 'vitest'
import { act, render, waitFor } from '@testing-library/react'
import type { FC } from 'react'
import {
  Outlet, RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter,
} from '@tanstack/react-router'
import { TimeWindowUrlSync } from './TimeWindowUrlSync'
import { DEFAULT_SPAN_MS, goLive, setWindow, timeWindowStore } from '../stores/timeWindow'

const FROM = '2026-12-05T10:00:00.000Z'
const TO = '2026-12-05T11:00:00.000Z'
// The app registers its own router type globally; this test builds a separate tree.
const Provider = RouterProvider as unknown as FC<{ router: unknown }>

function renderAt(path: string) {
  const root = createRootRoute({ component: () => <><TimeWindowUrlSync /><Outlet /></> })
  const children = [
    createRoute({ getParentRoute: () => root, path: '/', component: () => <div>home</div> }),
    createRoute({ getParentRoute: () => root, path: '/other', component: () => <div>other</div> }),
  ]
  const router = createRouter({
    routeTree: root.addChildren(children),
    history: createMemoryHistory({ initialEntries: [path] }),
  })
  render(<Provider router={router} />)
  return router
}

beforeEach(() => {
  timeWindowStore.setState(() => ({ live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS }))
})

describe('TimeWindowUrlSync', () => {
  it('unpins the window from a URL with from and to', async () => {
    renderAt(`/?from=${FROM}&to=${TO}`)

    await waitFor(() => expect(timeWindowStore.state.live).toBe(false))
    expect(timeWindowStore.state.from).toBe(Date.parse(FROM))
    expect(timeWindowStore.state.to).toBe(Date.parse(TO))
  })

  it('stays live without them', async () => {
    const router = renderAt('/')

    await waitFor(() => expect(router.state.status).toBe('idle'))
    expect(timeWindowStore.state.live).toBe(true)
  })

  it('writes an unpinned window into the URL and Live removes it', async () => {
    const router = renderAt('/')
    await waitFor(() => expect(router.state.status).toBe('idle'))

    act(() => setWindow(Date.parse(FROM), Date.parse(TO)))
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('from')).toBe(FROM))

    act(() => goLive())
    await waitFor(() => expect(router.history.location.search).not.toContain('from='))
  })

  it('keeps a past window when navigating to a page without params', async () => {
    const router = renderAt(`/?from=${FROM}&to=${TO}`)
    await waitFor(() => expect(timeWindowStore.state.live).toBe(false))

    act(() => router.history.push('/other'))

    await waitFor(() => {
      expect(router.history.location.pathname).toBe('/other')
      expect(new URLSearchParams(router.history.location.search).get('to')).toBe(TO)
    })
    expect(timeWindowStore.state.live).toBe(false)
  })
})
```

- [ ] **Step 2: Run them and see them fail.**
Run: `cd ui && pnpm exec vitest run src/stores/timeWindow.test.ts src/components/TimeWindowUrlSync.test.tsx`
Expected: FAIL: `Failed to resolve import "./timeWindow"` and `"./TimeWindowUrlSync"`.

- [ ] **Step 3: Implement.**

`ui/src/stores/timeWindow.ts`:
```ts
import { Store } from '@tanstack/store'
import { useEffect, useState } from 'react'

export const DEFAULT_SPAN_MS = 60 * 60 * 1000
export const MIN_SPAN_MS = 5 * 60 * 1000
/** Metrics retention: zooming out stops here. */
export const MAX_SPAN_MS = 90 * 24 * 60 * 60 * 1000

/** The one time window every telemetry view reads. Epoch ms; from/to are null while live. */
export interface TimeWindowState {
  live: boolean
  from: number | null
  to: number | null
  spanMs: number
}

export interface ResolvedWindow {
  live: boolean
  from: number
  to: number
  spanMs: number
}

export const timeWindowStore = new Store<TimeWindowState>({ live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS })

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

export function setLiveSpan(spanMs: number): void {
  goLive(spanMs)
}

export function resolveWindow(s: TimeWindowState, nowMs: number): ResolvedWindow {
  if (s.live || s.from === null || s.to === null) {
    return { live: true, from: nowMs - s.spanMs, to: nowMs, spanMs: s.spanMs }
  }
  return { live: false, from: s.from, to: s.to, spanMs: s.to - s.from }
}

export function parseWindowSearch(search: string): { from: number; to: number } | null {
  const p = new URLSearchParams(search)
  const f = p.get('from')
  const t = p.get('to')
  if (!f || !t) return null
  const from = Date.parse(f)
  const to = Date.parse(t)
  if (Number.isNaN(from) || Number.isNaN(to) || from >= to) return null
  return { from, to }
}

export function applyWindowToSearch(search: string, s: TimeWindowState): string {
  const p = new URLSearchParams(search)
  if (s.live || s.from === null || s.to === null) {
    p.delete('from')
    p.delete('to')
  } else {
    p.set('from', new Date(s.from).toISOString())
    p.set('to', new Date(s.to).toISOString())
  }
  const q = p.toString()
  return q ? `?${q}` : ''
}

export function formatSpan(ms: number): string {
  const minutes = Math.round(ms / 60_000)
  if (minutes < 60) return `${minutes}m`
  const hours = Math.round(minutes / 60)
  if (hours < 48) return `${hours}h`
  return `${Math.round(hours / 24)}d`
}

export function useTimeWindowState(): TimeWindowState {
  const [state, setState] = useState<TimeWindowState>(timeWindowStore.state)
  useEffect(() => {
    const sub = timeWindowStore.subscribe(() => setState(timeWindowStore.state))
    return () => sub.unsubscribe()
  }, [])
  return state
}

/** The window resolved against now (a live window moves with the clock on every render). */
export function useTimeWindow(): ResolvedWindow {
  return resolveWindow(useTimeWindowState(), Date.now())
}
```

`ui/src/components/TimeWindowUrlSync.tsx`:
```tsx
import { useEffect, useRef } from 'react'
import { useRouter, useRouterState } from '@tanstack/react-router'
import { applyWindowToSearch, parseWindowSearch, setWindow, timeWindowStore, type TimeWindowState } from '../stores/timeWindow'

type AppRouter = ReturnType<typeof useRouter>

function writeUrl(router: AppRouter, s: TimeWindowState): void {
  const loc = router.history.location
  const next = applyWindowToSearch(loc.search, s)
  if (next === loc.search) return
  router.history.replace(`${loc.pathname}${next}${loc.hash}`)
}

/** Keeps the shared time window and ?from=&to= in step. Mounted once, in the root route. */
export function TimeWindowUrlSync() {
  const router = useRouter()
  const searchStr = useRouterState({ select: s => s.location.searchStr })
  const initialised = useRef(false)

  // URL → store
  useEffect(() => {
    const parsed = parseWindowSearch(searchStr)
    const s = timeWindowStore.state
    if (!initialised.current) {
      initialised.current = true
      if (parsed) setWindow(parsed.from, parsed.to)
      return
    }
    if (parsed) {
      if (s.live || s.from !== parsed.from || s.to !== parsed.to) setWindow(parsed.from, parsed.to)
    } else if (!s.live) {
      writeUrl(router, s)
    }
  }, [searchStr, router])

  // store → URL
  useEffect(() => {
    const sub = timeWindowStore.subscribe(() => writeUrl(router, timeWindowStore.state))
    return () => sub.unsubscribe()
  }, [router])

  return null
}
```

`ui/src/components/TimeWindowBar.tsx`:
```tsx
import { formatSpan, goLive, setLiveSpan, setWindow, useTimeWindow } from '../stores/timeWindow'

const PRESETS: ReadonlyArray<readonly [string, number]> = [
  ['15m', 15 * 60_000], ['1h', 3_600_000], ['6h', 6 * 3_600_000],
  ['24h', 24 * 3_600_000], ['7d', 7 * 86_400_000], ['30d', 30 * 86_400_000],
]

const fmt = (ms: number) =>
  new Date(ms).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit' })

const btn = (active: boolean): React.CSSProperties => ({
  background: active ? 'var(--accent)' : 'none',
  color: active ? '#fff' : 'var(--ink-secondary)',
  border: '1px solid',
  borderColor: active ? 'var(--accent)' : 'var(--rule)',
  borderRadius: 'var(--radius-sm)',
  padding: '3px 10px',
  fontSize: 'var(--type-caption-size)',
  cursor: 'pointer',
  fontFamily: 'var(--font-body)',
})

/** Window label, span presets and the Live button; shared by every telemetry view. */
export function TimeWindowBar({ onLive }: { onLive?: () => void }) {
  const win = useTimeWindow()
  return (
    <div data-testid="time-window-bar" style={{ display: 'flex', gap: 6, alignItems: 'center', flexWrap: 'wrap', marginBottom: 16 }}>
      <span style={{ fontFamily: 'var(--font-mono)', fontSize: 'var(--type-caption-size)', color: 'var(--ink-secondary)', marginRight: 6 }}>
        {win.live ? `Live · last ${formatSpan(win.spanMs)}` : `${fmt(win.from)} – ${fmt(win.to)}`}
      </span>
      {PRESETS.map(([label, ms]) => (
        <button
          key={label}
          type="button"
          aria-pressed={Math.abs(win.spanMs - ms) < 1000}
          style={btn(Math.abs(win.spanMs - ms) < 1000)}
          onClick={() => (win.live ? setLiveSpan(ms) : setWindow(win.to - ms, win.to))}
        >
          {label}
        </button>
      ))}
      <button
        type="button"
        data-testid="time-window-live"
        disabled={win.live}
        style={{ ...btn(win.live), marginLeft: 6, opacity: win.live ? 0.7 : 1 }}
        onClick={() => { goLive(); onLive?.() }}
      >
        ● Live
      </button>
    </div>
  )
}
```

In `ui/src/routes/__root.tsx`, add `import { TimeWindowUrlSync } from '../components/TimeWindowUrlSync'` after the `ToastProvider` import, and replace
```tsx
      <ToastProvider>
        <Outlet />
```
with
```tsx
      <ToastProvider>
        <TimeWindowUrlSync />
        <Outlet />
```

- [ ] **Step 4: Run the tests and see them pass.**
Run: `cd ui && pnpm exec vitest run src/stores/timeWindow.test.ts src/components/TimeWindowUrlSync.test.tsx`
Expected: PASS.

- [ ] **Step 5: Commit.**
```bash
git add ui/src/stores/timeWindow.ts ui/src/stores/timeWindow.test.ts \
  ui/src/components/TimeWindowUrlSync.tsx ui/src/components/TimeWindowUrlSync.test.tsx \
  ui/src/components/TimeWindowBar.tsx ui/src/routes/__root.tsx
git commit -m "UI: shared telemetry time window synced to ?from=&to=

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 3: Steps, chunks and the series hooks (fetch, multiplexed SSE, gap refetch)

**Files:**
- Create: `ui/src/lib/telemetryStep.ts`, `ui/src/lib/seriesStream.ts`, `ui/src/test/fakeEventSource.ts`, `ui/src/hooks/useTelemetryStream.ts`, `ui/src/hooks/useSeriesChunks.ts`, `ui/src/hooks/useMetricsStream.tsx`, `ui/src/hooks/useLiveSeries.ts`
- Test: `ui/src/lib/telemetryStep.test.ts`, `ui/src/lib/seriesStream.test.ts`, `ui/src/hooks/useTelemetryStream.test.tsx`, `ui/src/hooks/useSeries.test.tsx`

**Interfaces:**
- Consumes: `telemetryApi` (incl. `metricsStreamUrl`), `seriesId`, `encodeSeriesKey`, `MAX_STREAM_SERIES`, `SeriesBucket`, `SeriesBucketEvent`, `MetricSeries`, `MetricKind`, `SeriesSpec`, and `markTelemetryAvailable`/`markTelemetryUnavailable` (all Task 1).
- Produces:
  - `STEP_LADDER_SECONDS`, `CHUNK_POINTS = 500`, `RETENTION_SECONDS`;
  - `chooseStep(spanSec, widthPx)`, `formatStep(sec)`;
  - `chunkSpanSeconds(step)`, `chunkStartFor(tSec, step)`, `chunkEndFor(chunkStart, step, nowSec)`, `chunksFor(visibleFromSec, visibleToSec, step, nowSec)`;
  - `seriesChunkKey(spec, step, chunkStart)` = `['telemetry','series', seriesId(spec), step, chunkStart]`;
  - `mergeBuckets(chunks)`, `toSeconds(iso)`;
  - `STREAM_EVENTS`, `type StreamEventName`, `useTelemetryStream(url | null, {onEvent, onReconnect?})` → `{connected}`;
  - `useSeriesChunks(spec, step, chunkStarts, nowSec)` → `{buckets, kind, unit, loading, error}`;
  - `class SeriesStreamRegistry`:
    - `register(key, {onBuckets, onGap})` returns an unregister function;
    - `keys()` returns the sorted distinct keys;
    - `onKeysChange(listener)` returns an unsubscribe function;
    - also `dispatch(event: SeriesBucketEvent)` and `refetchGaps()`.
  - `<MetricsStreamProvider live debounceMs?=300>` and `useMetricsStreamContext()` → `{registry, connected}`. The provider opens one EventSource for all registered keys, reconnects on a key-set change after the debounce, and refetches gaps after that change and after every reconnect.
  - `useLiveSeries(spec | null, step, live, onBuckets)` → `{connected}`. It registers `encodeSeriesKey(spec, step)` with the enclosing provider.
  - test helper `FakeEventSource` (`install()`, `latest()`, `open()`, `fail()`, `emit(name, data)`, `closed`, `url`).

- [ ] **Step 1: Write the failing tests.**

`ui/src/lib/telemetryStep.test.ts`:
```ts
import { describe, it, expect } from 'vitest'
import {
  chooseStep, chunkSpanSeconds, chunkStartFor, chunkEndFor, chunksFor, seriesChunkKey, mergeBuckets,
  formatStep, RETENTION_SECONDS,
} from './telemetryStep'

describe('chooseStep', () => {
  it.each([
    [60, 1000, 10],
    [3600, 1000, 10],          // 7.2 s/pt → 10 s
    [7200, 1000, 30],          // 14.4 → 30 s
    [6 * 3600, 1000, 60],      // 43.2 → 1 m
    [86_400, 1000, 300],       // 172.8 → 5 m
    [7 * 86_400, 1000, 3600],  // 1209.6 → 1 h
    [90 * 86_400, 1000, 21600],
    [90 * 86_400, 200, 86_400],
  ])('span %is over %ipx → step %is', (span, width, step) => {
    expect(chooseStep(span, width)).toBe(step)
  })

  it.each([[10, '10s'], [30, '30s'], [60, '1m'], [900, '15m'], [3600, '1h'], [21600, '6h'], [86_400, '1d']])(
    'formats %is as %s', (s, label) => expect(formatStep(s)).toBe(label))
})

describe('chunks', () => {
  const NOW = 1_000_000

  it('aligns chunks to 500 steps since the epoch', () => {
    expect(chunkSpanSeconds(10)).toBe(5000)
    expect(chunkStartFor(12_345, 10)).toBe(10_000)
    expect(chunkStartFor(12_345, 60)).toBe(0)
  })

  it('ends the newest chunk at the bucket after now', () => {
    expect(chunkEndFor(995_000, 10, 997_003)).toBe(997_010)
    expect(chunkEndFor(990_000, 10, 997_003)).toBe(995_000)
  })

  it.each([
    ['inside one chunk, far from both edges', 12_000, 13_000, [10_000]],
    ['near the left edge → adds the previous chunk', 10_100, 10_900, [5_000, 10_000]],
    ['near the right edge → adds the next chunk', 14_000, 14_500, [10_000, 15_000]],
    ['spanning two chunks', 13_000, 17_000, [10_000, 15_000]],
  ])('%s', (_label, from, to, expected) => {
    expect(chunksFor(from, to, 10, NOW)).toEqual(expected)
  })

  it('never requests future chunks or chunks past retention', () => {
    expect(chunksFor(998_000, 999_900, 10, 999_950)).toEqual([995_000])   // the next chunk would be in the future
    const old = NOW - RETENTION_SECONDS - 100_000
    expect(chunksFor(old, old + 1000, 10, NOW).every(c => c + 5000 > NOW - RETENTION_SECONDS)).toBe(true)
  })

  it('keys chunks by series, step and chunk start', () => {
    const spec = { name: 'joxette.messages.written', tags: { topic: 'orders' } }
    expect(seriesChunkKey(spec, 10, 10_000)).toEqual(['telemetry', 'series', 'joxette.messages.written|topic=orders', 10, 10_000])
    expect(seriesChunkKey(spec, 30, 0)).not.toEqual(seriesChunkKey(spec, 10, 0))
  })

  it('merges chunks sorted by time, later chunks winning', () => {
    const b = (t: string, value: number | null) => ({ t, value, min: null, max: null })
    expect(mergeBuckets([[b('1970-01-01T00:00:20Z', 2)], [b('1970-01-01T00:00:10Z', 1), b('1970-01-01T00:00:20Z', 3)]]))
      .toEqual([b('1970-01-01T00:00:10Z', 1), b('1970-01-01T00:00:20Z', 3)])
  })
})
```

`ui/src/test/fakeEventSource.ts`:
```ts
import { vi } from 'vitest'

type Listener = (e: MessageEvent) => void

/** Minimal EventSource for hook tests: emit named events, open/fail the connection. */
export class FakeEventSource {
  static instances: FakeEventSource[] = []
  readonly url: string
  onopen: ((e: Event) => void) | null = null
  onerror: ((e: Event) => void) | null = null
  closed = false
  private readonly listeners = new Map<string, Set<Listener>>()

  constructor(url: string | URL) {
    this.url = String(url)
    FakeEventSource.instances.push(this)
  }

  addEventListener(name: string, l: Listener): void {
    if (!this.listeners.has(name)) this.listeners.set(name, new Set())
    this.listeners.get(name)!.add(l)
  }

  removeEventListener(name: string, l: Listener): void {
    this.listeners.get(name)?.delete(l)
  }

  close(): void {
    this.closed = true
  }

  open(): void {
    this.onopen?.(new Event('open'))
  }

  fail(): void {
    this.onerror?.(new Event('error'))
  }

  emit(name: string, data: unknown): void {
    const e = new MessageEvent(name, { data: typeof data === 'string' ? data : JSON.stringify(data) })
    this.listeners.get(name)?.forEach(l => l(e))
  }

  static install(): void {
    FakeEventSource.instances = []
    vi.stubGlobal('EventSource', FakeEventSource)
  }

  static latest(): FakeEventSource {
    const s = FakeEventSource.instances.at(-1)
    if (!s) throw new Error('no EventSource was created')
    return s
  }
}
```

`ui/src/hooks/useTelemetryStream.test.tsx`:
```tsx
// @vitest-environment jsdom
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import { act, renderHook } from '@testing-library/react'
import { useTelemetryStream } from './useTelemetryStream'
import { FakeEventSource } from '../test/fakeEventSource'
import { telemetryStatusStore } from '../stores/telemetryStatus'

beforeEach(() => {
  FakeEventSource.install()
  telemetryStatusStore.setState(() => ({ available: true, detail: null }))
})
afterEach(() => { vi.unstubAllGlobals() })

describe('useTelemetryStream', () => {
  it('delivers named events and tracks the connection', () => {
    const onEvent = vi.fn()
    const { result } = renderHook(() => useTelemetryStream('http://x/stream', { onEvent }))
    const es = FakeEventSource.latest()

    act(() => es.open())
    expect(result.current.connected).toBe(true)
    act(() => es.emit('bucket', { t: '2026-12-05T10:00:00Z', value: 1, min: null, max: null }))
    expect(onEvent).toHaveBeenCalledWith('bucket', expect.stringContaining('"value":1'))

    act(() => es.fail())
    expect(result.current.connected).toBe(false)
  })

  it('calls onReconnect on every open after the first, not on the first', () => {
    const onReconnect = vi.fn()
    renderHook(() => useTelemetryStream('http://x/stream', { onEvent: () => {}, onReconnect }))
    const es = FakeEventSource.latest()

    act(() => es.open())
    expect(onReconnect).not.toHaveBeenCalled()
    act(() => { es.fail(); es.open() })
    expect(onReconnect).toHaveBeenCalledTimes(1)
  })

  it('marks telemetry unavailable, then available with a gap refetch', () => {
    const onReconnect = vi.fn()
    renderHook(() => useTelemetryStream('http://x/stream', { onEvent: () => {}, onReconnect }))
    const es = FakeEventSource.latest()

    act(() => es.emit('unavailable', { detail: 'Telemetry unavailable: down' }))
    expect(telemetryStatusStore.state).toEqual({ available: false, detail: 'Telemetry unavailable: down' })

    act(() => es.emit('available', {}))
    expect(telemetryStatusStore.state.available).toBe(true)
    expect(onReconnect).toHaveBeenCalledTimes(1)
  })

  it('opens nothing for a null URL and closes on unmount', () => {
    renderHook(() => useTelemetryStream(null, { onEvent: () => {} }))
    expect(FakeEventSource.instances).toHaveLength(0)

    const { unmount } = renderHook(() => useTelemetryStream('http://x/stream', { onEvent: () => {} }))
    unmount()
    expect(FakeEventSource.latest().closed).toBe(true)
  })
})
```

`ui/src/lib/seriesStream.test.ts`:
```ts
import { describe, it, expect, vi } from 'vitest'
import { SeriesStreamRegistry } from './seriesStream'

const bucket = { t: '2026-12-05T10:00:00Z', value: 1, min: null, max: null }
const noop = { onBuckets: () => {}, onGap: () => {} }

describe('SeriesStreamRegistry', () => {
  it('lists distinct keys sorted and notifies only when the key set changes', () => {
    const r = new SeriesStreamRegistry()
    const changed = vi.fn()
    r.onKeysChange(changed)

    const offB = r.register('b||10', noop)
    const offA = r.register('a||10', noop)
    const offA2 = r.register('a||10', noop)
    expect(r.keys()).toEqual(['a||10', 'b||10'])
    expect(changed).toHaveBeenCalledTimes(2)

    offA2()
    expect(changed).toHaveBeenCalledTimes(2)   // a||10 is still registered
    offA()
    offB()
    expect(r.keys()).toEqual([])
    expect(changed).toHaveBeenCalledTimes(4)
  })

  it('routes a bucket event only to its series, without the series field', () => {
    const r = new SeriesStreamRegistry()
    const a = vi.fn()
    const b = vi.fn()
    r.register('a||10', { onBuckets: a, onGap: () => {} })
    r.register('b||10', { onBuckets: b, onGap: () => {} })

    r.dispatch({ series: 'a||10', ...bucket })

    expect(a).toHaveBeenCalledWith([bucket])
    expect(b).not.toHaveBeenCalled()
  })

  it('fans a gap refetch out to every registration', () => {
    const r = new SeriesStreamRegistry()
    const g1 = vi.fn()
    const g2 = vi.fn()
    r.register('a||10', { onBuckets: () => {}, onGap: g1 })
    r.register('b||30', { onBuckets: () => {}, onGap: g2 })

    r.refetchGaps()

    expect(g1).toHaveBeenCalledTimes(1)
    expect(g2).toHaveBeenCalledTimes(1)
  })
})
```

`ui/src/hooks/useSeries.test.tsx`:
```tsx
// @vitest-environment jsdom
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import { act, renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { telemetryApi, type MetricSeries, type SeriesBucket, type SeriesSpec } from '../api/telemetry'
import { seriesChunkKey } from '../lib/telemetryStep'
import { useSeriesChunks } from './useSeriesChunks'
import { useLiveSeries } from './useLiveSeries'
import { MetricsStreamProvider } from './useMetricsStream'
import { FakeEventSource } from '../test/fakeEventSource'

const SPEC: SeriesSpec = { name: 'joxette.messages.written', tags: { topic: 'orders' } }
const LAG: SeriesSpec = { name: 'joxette.consumer.lag', tags: {} }
const WRITTEN_KEY = 'joxette.messages.written|topic=orders|10'

function wrapper() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>
}

const bucket = (sec: number, value: number | null): SeriesBucket =>
  ({ t: new Date(sec * 1000).toISOString(), value, min: null, max: null })

function seriesOf(buckets: SeriesBucket[], step = 10): MetricSeries {
  return { name: SPEC.name, tags: SPEC.tags, kind: 'COUNTER', unit: null, stepSeconds: step, from: '', to: '', buckets }
}

/** Query client + the page-level metrics stream; debounce 0 so tests need no timers. */
function liveWrapper(live = true) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={qc}>
      <MetricsStreamProvider live={live} debounceMs={0}>{children}</MetricsStreamProvider>
    </QueryClientProvider>
  )
}

/** Lets pending effects and zero-delay timers run. */
const flush = () => act(() => new Promise<void>(resolve => setTimeout(resolve, 0)))

beforeEach(() => { FakeEventSource.install() })
afterEach(() => { vi.restoreAllMocks(); vi.unstubAllGlobals() })

describe('useSeriesChunks', () => {
  it('fetches one query per chunk at the step and merges them', async () => {
    const spy = vi.spyOn(telemetryApi, 'series').mockImplementation(async (_spec, fromMs) =>
      seriesOf([bucket(fromMs / 1000, fromMs / 1000)]))

    const { result } = renderHook(() => useSeriesChunks(SPEC, 10, [0, 5000], 1_000_000), { wrapper: wrapper() })

    await waitFor(() => expect(result.current.buckets).toHaveLength(2))
    expect(spy.mock.calls.map(c => [c[1], c[2], c[3]])).toEqual([[0, 5_000_000, 10], [5_000_000, 10_000_000, 10]])
    expect(result.current.buckets.map(b => b.value)).toEqual([0, 5000])
    expect(result.current.kind).toBe('COUNTER')
  })

  it('uses new cache keys when the step changes', async () => {
    const spy = vi.spyOn(telemetryApi, 'series').mockResolvedValue(seriesOf([]))
    const { rerender } = renderHook(({ step }) => useSeriesChunks(SPEC, step, [0], 1_000_000),
      { wrapper: wrapper(), initialProps: { step: 10 } })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(1))

    rerender({ step: 30 })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(2))
    expect(spy.mock.calls[1][3]).toBe(30)
  })

  it('keeps separate cache entries for different aggs of one metric', async () => {
    const spy = vi.spyOn(telemetryApi, 'series').mockResolvedValue(seriesOf([]))
    const w = wrapper()
    const sum = renderHook(() => useSeriesChunks({ ...LAG, agg: 'sum' }, 10, [0], 1_000_000), { wrapper: w })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(1))
    const avg = renderHook(() => useSeriesChunks(LAG, 10, [0], 1_000_000), { wrapper: w })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(2))

    expect(spy.mock.calls.map(c => c[0].agg)).toEqual(['sum', undefined])
    expect(seriesChunkKey({ ...LAG, agg: 'sum' }, 10, 0)).not.toEqual(seriesChunkKey(LAG, 10, 0))
    sum.unmount()
    avg.unmount()
  })
})

describe('useLiveSeries on the page-level metrics stream', () => {
  it('opens one connection for every chart and routes buckets by series id', async () => {
    const onWritten = vi.fn()
    const onLag = vi.fn()
    renderHook(() => {
      useLiveSeries(SPEC, 10, true, onWritten)
      useLiveSeries(LAG, 10, true, onLag)
    }, { wrapper: liveWrapper() })

    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    const es = FakeEventSource.latest()
    expect(new URL(es.url).searchParams.getAll('series')).toEqual(['joxette.consumer.lag||10', WRITTEN_KEY])

    act(() => es.emit('bucket', { series: WRITTEN_KEY, ...bucket(1_000, 4.2) }))
    expect(onWritten).toHaveBeenCalledWith([bucket(1_000, 4.2)])
    expect(onLag).not.toHaveBeenCalled()
  })

  it('opens no connection while the window is not live', async () => {
    renderHook(() => useLiveSeries(SPEC, 10, true, vi.fn()), { wrapper: liveWrapper(false) })
    await flush()
    expect(FakeEventSource.instances).toHaveLength(0)
  })

  it('reconnects with the new key set when a zoom changes the step, and refetches the gap', async () => {
    const spy = vi.spyOn(telemetryApi, 'series').mockResolvedValue(seriesOf([], 30))
    const { rerender } = renderHook(({ step }) => useLiveSeries(SPEC, step, true, vi.fn()),
      { wrapper: liveWrapper(), initialProps: { step: 10 } })
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    const first = FakeEventSource.latest()

    rerender({ step: 30 })

    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
    expect(first.closed).toBe(true)
    expect(new URL(FakeEventSource.latest().url).searchParams.getAll('series'))
      .toEqual(['joxette.messages.written|topic=orders|30'])
    await waitFor(() => expect(spy).toHaveBeenCalled())
    expect(spy.mock.calls[0][3]).toBe(30)
  })

  it('refetches the gap from the last pushed bucket on reconnect', async () => {
    vi.spyOn(Date, 'now').mockReturnValue(1_030_000)   // now = 1030 s, so the gap starts at the last bucket (1000 s)
    const onBuckets = vi.fn()
    const spy = vi.spyOn(telemetryApi, 'series').mockResolvedValue(seriesOf([bucket(1_000, 4.2), bucket(1_010, null), bucket(1_020, 7)]))
    renderHook(() => useLiveSeries(SPEC, 10, true, onBuckets), { wrapper: liveWrapper() })
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    const es = FakeEventSource.latest()

    act(() => { es.open(); es.emit('bucket', { series: WRITTEN_KEY, ...bucket(1_000, 4.2) }) })
    act(() => { es.fail(); es.open() })

    await waitFor(() => expect(onBuckets).toHaveBeenLastCalledWith([bucket(1_000, 4.2), bucket(1_020, 7)]))
    expect(spy.mock.calls[0].slice(1)).toEqual([1_000_000, 1_040_000, 10])
  })
})
```

- [ ] **Step 2: Run them and see them fail.**
Run: `cd ui && pnpm exec vitest run src/lib/telemetryStep.test.ts src/lib/seriesStream.test.ts src/hooks/useTelemetryStream.test.tsx src/hooks/useSeries.test.tsx`
Expected: FAIL: unresolved imports `./telemetryStep`, `./seriesStream`, `./useTelemetryStream`, `./useSeriesChunks`, `./useMetricsStream` and `./useLiveSeries`.

- [ ] **Step 3: Implement.**

`ui/src/lib/telemetryStep.ts`:
```ts
import { seriesId, type SeriesBucket, type SeriesSpec } from '../api/telemetry'

export const STEP_LADDER_SECONDS = [10, 30, 60, 300, 900, 3600, 21_600, 86_400] as const
/** Points per chunk; well under the server's 2000-point cap. */
export const CHUNK_POINTS = 500
/** Metrics retention: nothing older is ever requested. */
export const RETENTION_SECONDS = 90 * 86_400
const EDGE_MARGIN = 0.25

/** About one point per 2 px, rounded up to the ladder. */
export function chooseStep(spanSeconds: number, widthPx: number): number {
  const points = Math.max(1, Math.floor(widthPx / 2))
  const raw = spanSeconds / points
  for (const s of STEP_LADDER_SECONDS) if (s >= raw) return s
  return STEP_LADDER_SECONDS[STEP_LADDER_SECONDS.length - 1]
}

export function formatStep(seconds: number): string {
  if (seconds < 60) return `${seconds}s`
  if (seconds < 3600) return `${seconds / 60}m`
  if (seconds < 86_400) return `${seconds / 3600}h`
  return `${seconds / 86_400}d`
}

export function chunkSpanSeconds(step: number): number {
  return step * CHUNK_POINTS
}

export function chunkStartFor(tSec: number, step: number): number {
  const span = chunkSpanSeconds(step)
  return Math.floor(tSec / span) * span
}

/** End of a chunk request; the chunk holding now stops at the bucket after now (no future gaps). */
export function chunkEndFor(chunkStart: number, step: number, nowSec: number): number {
  const end = chunkStart + chunkSpanSeconds(step)
  const liveEnd = (Math.floor(nowSec / step) + 1) * step
  return Math.min(end, Math.max(liveEnd, chunkStart + step))
}

/**
 * Chunk starts covering the visible range, plus the neighbour chunk on a side whose loaded
 * edge is within a quarter chunk of the view. Never in the future, never past retention.
 */
export function chunksFor(visibleFrom: number, visibleTo: number, step: number, nowSec: number): number[] {
  const span = chunkSpanSeconds(step)
  const margin = span * EDGE_MARGIN
  const oldest = chunkStartFor(nowSec - RETENTION_SECONDS, step)
  const newest = chunkStartFor(nowSec, step)
  let first = chunkStartFor(visibleFrom, step)
  let last = chunkStartFor(visibleTo, step)
  if (visibleFrom - first < margin) first -= span
  if (last + span - visibleTo < margin) last += span
  first = Math.max(first, oldest)
  last = Math.min(last, newest)
  const out: number[] = []
  for (let c = first; c <= last; c += span) out.push(c)
  return out
}

export function seriesChunkKey(spec: SeriesSpec, step: number, chunkStart: number) {
  return ['telemetry', 'series', seriesId(spec), step, chunkStart] as const
}

export function toSeconds(iso: string): number {
  return Math.floor(Date.parse(iso) / 1000)
}

/** Concatenates chunks, de-duplicated by bucket time (later wins), ascending. */
export function mergeBuckets(chunks: SeriesBucket[][]): SeriesBucket[] {
  const byTime = new Map<number, SeriesBucket>()
  for (const chunk of chunks) for (const b of chunk) byTime.set(toSeconds(b.t), b)
  return [...byTime.entries()].sort((a, b) => a[0] - b[0]).map(([, b]) => b)
}
```

`ui/src/hooks/useTelemetryStream.ts`:
```ts
import { useEffect, useRef, useState } from 'react'
import { markTelemetryAvailable, markTelemetryUnavailable } from '../stores/telemetryStatus'

export const STREAM_EVENTS = ['bucket', 'flow', 'unavailable', 'available'] as const
export type StreamEventName = (typeof STREAM_EVENTS)[number]

export interface StreamHandlers {
  onEvent: (name: StreamEventName, data: string) => void
  /** After a reconnect or an `available` event: refetch the gap with the GET endpoint. */
  onReconnect?: () => void
}

function detailOf(data: string): string {
  try {
    const parsed = JSON.parse(data) as { detail?: string }
    return parsed.detail || 'Telemetry unavailable'
  } catch {
    return data || 'Telemetry unavailable'
  }
}

/** One telemetry SSE stream; EventSource reconnects by itself. Never relies on Last-Event-ID. */
export function useTelemetryStream(url: string | null, handlers: StreamHandlers): { connected: boolean } {
  const [connected, setConnected] = useState(false)
  const ref = useRef(handlers)
  ref.current = handlers

  useEffect(() => {
    if (!url) {
      setConnected(false)
      return
    }
    const es = new EventSource(url)
    let opened = false
    es.onopen = () => {
      setConnected(true)
      if (opened) ref.current.onReconnect?.()
      opened = true
    }
    es.onerror = () => setConnected(false)
    const listeners = STREAM_EVENTS.map(name => {
      const listener = (e: MessageEvent) => {
        const data = String(e.data)
        if (name === 'unavailable') {
          markTelemetryUnavailable(detailOf(data))
        } else {
          markTelemetryAvailable()
          if (name === 'available') ref.current.onReconnect?.()
        }
        ref.current.onEvent(name, data)
      }
      es.addEventListener(name, listener as EventListener)
      return [name, listener] as const
    })
    return () => {
      listeners.forEach(([name, listener]) => es.removeEventListener(name, listener as EventListener))
      es.close()
    }
  }, [url])

  return { connected }
}
```

`ui/src/hooks/useSeriesChunks.ts`:
```ts
import { useMemo } from 'react'
import { useQueries } from '@tanstack/react-query'
import { telemetryApi, type MetricKind, type MetricSeries, type SeriesBucket, type SeriesSpec } from '../api/telemetry'
import { chunkEndFor, chunkStartFor, mergeBuckets, seriesChunkKey } from '../lib/telemetryStep'

export interface SeriesChunksResult {
  buckets: SeriesBucket[]
  kind: MetricKind | null
  unit: string | null
  loading: boolean
  error: Error | null
}

/** One cached query per (series, step, chunkStart); panning back to a loaded chunk is instant. */
export function useSeriesChunks(spec: SeriesSpec, step: number, chunkStarts: number[], nowSec: number): SeriesChunksResult {
  const newest = chunkStartFor(nowSec, step)
  const results = useQueries({
    queries: chunkStarts.map(start => ({
      queryKey: seriesChunkKey(spec, step, start),
      queryFn: () => telemetryApi.series(spec, start * 1000,
        chunkEndFor(start, step, Math.floor(Date.now() / 1000)) * 1000, step),
      staleTime: start === newest ? 0 : Infinity,
      gcTime: 10 * 60_000,
      retry: false,
    })),
  })
  const stamp = results.map(r => `${r.dataUpdatedAt}:${r.errorUpdatedAt}:${r.isLoading}`).join(',')
  return useMemo(() => {
    const series = results.map(r => r.data).filter((d): d is MetricSeries => d != null)
    const failed = results.find(r => r.error)
    return {
      buckets: mergeBuckets(series.map(s => s.buckets)),
      kind: series.find(s => s.kind !== null)?.kind ?? null,
      unit: series.find(s => s.unit !== null)?.unit ?? null,
      loading: results.some(r => r.isLoading),
      error: (failed?.error as Error | undefined) ?? null,
    }
  // `results` is a new array each render; `stamp` captures everything the result depends on.
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [stamp])
}
```

`ui/src/lib/seriesStream.ts`:
```ts
import type { SeriesBucket, SeriesBucketEvent } from '../api/telemetry'

export interface SeriesRegistration {
  onBuckets: (buckets: SeriesBucket[]) => void
  /** Refetch this series' gap with GET (after a reconnect or a key-set change). */
  onGap: () => void
}

/**
 * The charts subscribed to one multiplexed metrics stream. Several charts may register the
 * same key; listeners hear only about changes to the set of distinct keys.
 */
export class SeriesStreamRegistry {
  private readonly byKey = new Map<string, Set<SeriesRegistration>>()
  private readonly listeners = new Set<() => void>()

  register(key: string, registration: SeriesRegistration): () => void {
    let set = this.byKey.get(key)
    const isNewKey = set === undefined
    if (!set) {
      set = new Set()
      this.byKey.set(key, set)
    }
    set.add(registration)
    if (isNewKey) this.notify()
    return () => {
      const current = this.byKey.get(key)
      if (!current || !current.delete(registration)) return
      if (current.size === 0) {
        this.byKey.delete(key)
        this.notify()
      }
    }
  }

  keys(): string[] {
    return [...this.byKey.keys()].sort()
  }

  onKeysChange(listener: () => void): () => void {
    this.listeners.add(listener)
    return () => { this.listeners.delete(listener) }
  }

  dispatch(event: SeriesBucketEvent): void {
    const { series, ...bucket } = event
    this.byKey.get(series)?.forEach(r => r.onBuckets([bucket]))
  }

  refetchGaps(): void {
    for (const set of this.byKey.values()) set.forEach(r => r.onGap())
  }

  private notify(): void {
    this.listeners.forEach(l => l())
  }
}
```

`ui/src/hooks/useMetricsStream.tsx`:
```tsx
import { createContext, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { MAX_STREAM_SERIES, telemetryApi, type SeriesBucketEvent } from '../api/telemetry'
import { SeriesStreamRegistry } from '../lib/seriesStream'
import { useTelemetryStream } from './useTelemetryStream'

interface MetricsStreamContextValue {
  registry: SeriesStreamRegistry
  connected: boolean
}

const MetricsStreamContext = createContext<MetricsStreamContextValue | null>(null)

export const KEY_SET_DEBOUNCE_MS = 300

/**
 * One multiplexed SSE connection to /metrics/stream for every chart on the page. A key-set
 * change (chart added or removed, new step after a zoom, topic filter) reconnects with the
 * new set after a debounce; events pushed in between are refetched with GET by each chart.
 */
export function MetricsStreamProvider({ live, debounceMs = KEY_SET_DEBOUNCE_MS, children }:
  { live: boolean; debounceMs?: number; children: ReactNode }) {
  const registryRef = useRef<SeriesStreamRegistry | null>(null)
  if (!registryRef.current) registryRef.current = new SeriesStreamRegistry()
  const registry = registryRef.current
  const [keys, setKeys] = useState<string[]>([])

  useEffect(() => {
    let timer: number | undefined
    const off = registry.onKeysChange(() => {
      window.clearTimeout(timer)
      timer = window.setTimeout(() => setKeys(registry.keys()), debounceMs)
    })
    setKeys(registry.keys())   // charts register in their own effects, which run before this one
    return () => {
      off()
      window.clearTimeout(timer)
    }
  }, [registry, debounceMs])

  const url = live && keys.length > 0 ? telemetryApi.metricsStreamUrl(keys.slice(0, MAX_STREAM_SERIES)) : null

  // A new key set means a new connection: fetch what was pushed in between.
  const previousUrl = useRef<string | null>(null)
  useEffect(() => {
    if (previousUrl.current !== null && url !== null && previousUrl.current !== url) registry.refetchGaps()
    previousUrl.current = url
  }, [url, registry])

  const { connected } = useTelemetryStream(url, {
    onEvent: (name, data) => {
      if (name === 'bucket') registry.dispatch(JSON.parse(data) as SeriesBucketEvent)
    },
    onReconnect: () => registry.refetchGaps(),
  })

  const value = useMemo(() => ({ registry, connected }), [registry, connected])
  return <MetricsStreamContext.Provider value={value}>{children}</MetricsStreamContext.Provider>
}

export function useMetricsStreamContext(): MetricsStreamContextValue {
  const ctx = useContext(MetricsStreamContext)
  if (!ctx) throw new Error('useLiveSeries must be used inside <MetricsStreamProvider>')
  return ctx
}
```

`ui/src/hooks/useLiveSeries.ts`:
```ts
import { useCallback, useEffect, useRef } from 'react'
import { encodeSeriesKey, telemetryApi, type SeriesBucket, type SeriesSpec } from '../api/telemetry'
import { toSeconds } from '../lib/telemetryStep'
import { useMetricsStreamContext } from './useMetricsStream'

const MAX_POINTS = 2000

/**
 * Live edge of one series on the page's multiplexed metrics stream: the buckets pushed for
 * this chart's key, plus a GET refetch of the gap after every reconnect or key-set change
 * (from the last pushed bucket, or the last 10 steps).
 */
export function useLiveSeries(spec: SeriesSpec | null, step: number, live: boolean,
                              onBuckets: (buckets: SeriesBucket[]) => void): { connected: boolean } {
  const { registry, connected } = useMetricsStreamContext()
  const lastT = useRef<number | null>(null)
  const callback = useRef(onBuckets)
  callback.current = onBuckets
  const specRef = useRef(spec)
  specRef.current = spec
  const key = spec ? encodeSeriesKey(spec, step) : null

  const refetchGap = useCallback(async () => {
    const s = specRef.current
    if (!s) return
    const nowSec = Math.floor(Date.now() / 1000)
    const toSec = (Math.floor(nowSec / step) + 1) * step
    const fromSec = Math.max(lastT.current ?? toSec - 10 * step, toSec - (MAX_POINTS - 1) * step)
    try {
      const series = await telemetryApi.series(s, fromSec * 1000, toSec * 1000, step)
      const filled = series.buckets.filter(b => b.value !== null)
      if (filled.length === 0) return
      lastT.current = Math.max(lastT.current ?? 0, ...filled.map(b => toSeconds(b.t)))
      callback.current(filled)
    } catch {
      // the status store already shows the outage; the next reconnect retries
    }
  // `key` stands in for `spec`, whose object identity changes on every render
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key, step])

  useEffect(() => {
    if (!key || !live) return
    lastT.current = null   // a new key (e.g. a new step) starts its own gap baseline
    return registry.register(key, {
      onBuckets: buckets => {
        for (const b of buckets) {
          const t = toSeconds(b.t)
          lastT.current = Math.max(lastT.current ?? t, t)
        }
        callback.current(buckets)
      },
      onGap: () => { void refetchGap() },
    })
  }, [key, live, registry, refetchGap])

  return { connected: live && key !== null && connected }
}
```

- [ ] **Step 4: Run the tests and see them pass.**
Run: `cd ui && pnpm exec vitest run src/lib/telemetryStep.test.ts src/lib/seriesStream.test.ts src/hooks/useTelemetryStream.test.tsx src/hooks/useSeries.test.tsx`
Expected: PASS.

- [ ] **Step 5: Commit.**
```bash
git add ui/src/lib/telemetryStep.ts ui/src/lib/telemetryStep.test.ts ui/src/lib/seriesStream.ts ui/src/lib/seriesStream.test.ts \
  ui/src/test/fakeEventSource.ts ui/src/hooks/useTelemetryStream.ts ui/src/hooks/useTelemetryStream.test.tsx \
  ui/src/hooks/useSeriesChunks.ts ui/src/hooks/useMetricsStream.tsx ui/src/hooks/useLiveSeries.ts ui/src/hooks/useSeries.test.tsx
git commit -m "UI: step selection, chunked series queries and one multiplexed metrics stream with gap refetch

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 4: `lightweight-charts` `/metrics` page with linked zoom, pan and crosshair

**Files:**
- Modify: `ui/package.json`, `ui/pnpm-lock.yaml` (`lightweight-charts`)
- Create: `ui/src/lib/chartSync.ts`, `ui/src/hooks/useElementWidth.ts`, `ui/src/components/telemetry/MetricChart.tsx`
- Move: `ui/src/routes/metrics/index.tsx` → `ui/src/routes/metrics/prometheus.tsx` (route `/metrics/prometheus`)
- Create: `ui/src/routes/metrics/index.tsx` (new page)
- Modify: `ui/src/routeTree.gen.ts` (regenerated)
- Test: `ui/src/lib/chartSync.test.ts`

**Interfaces:**
- Consumes: Tasks 1–3 (`useSeriesChunks`, `useLiveSeries`, `MetricsStreamProvider`, `chooseStep`, `chunksFor`, `formatStep`, `RETENTION_SECONDS`, `toSeconds`, `useTimeWindow`, `setWindow`, `setLiveSpan`, `timeWindowStore`, `TimeWindowBar`, `TelemetryUnavailableBanner`), and `topicsApi.list` from `client.ts`.
- Produces:
  - `TimeRange {from, to}` (epoch seconds); `SyncMember {getRange, setRange, showCrosshairAt, hideCrosshair, scrollToRealTime}`.
  - `class ChartSyncGroup(onRangeChange)` with `register`, `rangeChanged`, `setRange`, `currentRange`, `crosshairMoved`, `scrollToRealTime` and `setTolerance`.
  - `useElementWidth(ref)`.
  - `ChartDef {id, title, subtitle, name, agg?: SeriesAgg, format(v, unit)}` and `<MetricChart def spec step chunks nowSec live group />`, with `data-testid="metric-chart-<id>"`.
  - The `/metrics` page, with `data-testid="metrics-step"`.

- [ ] **Step 1: Add the dependency and re-check the API against the installed typings.**
Run: `cd ui && pnpm add lightweight-charts@^5.3.0 && grep -cE "attributionLogo: boolean|scrollToRealTime\(\): void|setVisibleLogicalRange\(range: IRange<number>\): void|subscribeVisibleLogicalRangeChange\(handler|setCrosshairPosition\(price: number|update\(bar: TData, historicalUpdate\?: boolean\): void|lineSeries as LineSeries" node_modules/lightweight-charts/dist/typings.d.ts`
Expected: the install succeeds and the count is at least `7`. These are the exact signatures this task uses, verified against the 5.3.0 typings.

- [ ] **Step 2: Write the failing test.** `ui/src/lib/chartSync.test.ts`:
```ts
import { describe, it, expect, vi } from 'vitest'
import { ChartSyncGroup, type SyncMember, type TimeRange } from './chartSync'

class FakeMember implements SyncMember {
  range: TimeRange | null
  set = vi.fn((r: TimeRange) => { this.range = r })
  shown: number[] = []
  hidden = 0
  scrolled = 0
  constructor(range: TimeRange | null = null) { this.range = range }
  getRange() { return this.range }
  setRange(r: TimeRange) { this.set(r) }
  showCrosshairAt(t: number) { this.shown.push(t) }
  hideCrosshair() { this.hidden++ }
  scrollToRealTime() { this.scrolled++ }
}

const R = { from: 1000, to: 4600 }

describe('ChartSyncGroup', () => {
  it('propagates a user range change to the other charts and reports it once', () => {
    const onChange = vi.fn()
    const g = new ChartSyncGroup(onChange)
    const a = new FakeMember(), b = new FakeMember(), c = new FakeMember(R)
    g.register('a', a); g.register('b', b); g.register('c', c)

    g.rangeChanged('a', R)

    expect(a.set).not.toHaveBeenCalled()
    expect(b.set).toHaveBeenCalledWith(R)
    expect(c.set).not.toHaveBeenCalled()   // already showing R
    expect(onChange).toHaveBeenCalledTimes(1)
  })

  it('ignores the echo of its own propagation within the tolerance', () => {
    const onChange = vi.fn()
    const g = new ChartSyncGroup(onChange)
    g.setTolerance(10)
    const a = new FakeMember(), b = new FakeMember()
    g.register('a', a); g.register('b', b)

    g.rangeChanged('a', R)
    g.rangeChanged('b', { from: R.from + 5, to: R.to - 5 })

    expect(onChange).toHaveBeenCalledTimes(1)
    expect(a.set).not.toHaveBeenCalled()
  })

  it('applies a programmatic range to every chart without reporting it', () => {
    const onChange = vi.fn()
    const g = new ChartSyncGroup(onChange)
    const a = new FakeMember(), b = new FakeMember()
    g.register('a', a); g.register('b', b)

    g.setRange(R)

    expect(a.set).toHaveBeenCalledWith(R)
    expect(b.set).toHaveBeenCalledWith(R)
    expect(onChange).not.toHaveBeenCalled()
    expect(g.currentRange()).toEqual(R)
  })

  it('aligns a newly registered chart to the current range', () => {
    const g = new ChartSyncGroup(() => {})
    g.setRange(R)
    const late = new FakeMember()
    g.register('late', late)
    expect(late.set).toHaveBeenCalledWith(R)
  })

  it('shares the crosshair and clears it when the pointer leaves', () => {
    const g = new ChartSyncGroup(() => {})
    const a = new FakeMember(), b = new FakeMember()
    g.register('a', a); g.register('b', b)

    g.crosshairMoved('a', 1234)
    g.crosshairMoved('a', null)

    expect(a.shown).toEqual([])
    expect(b.shown).toEqual([1234])
    expect(b.hidden).toBe(1)
  })

  it('scrolls every chart to real time and stops syncing unregistered charts', () => {
    const g = new ChartSyncGroup(() => {})
    const a = new FakeMember(), b = new FakeMember()
    g.register('a', a)
    const unregister = g.register('b', b)
    unregister()

    g.scrollToRealTime()
    g.rangeChanged('a', R)

    expect(a.scrolled).toBe(1)
    expect(b.scrolled).toBe(0)
    expect(b.set).not.toHaveBeenCalled()
  })
})
```

- [ ] **Step 3: Run it and see it fail.**
Run: `cd ui && pnpm exec vitest run src/lib/chartSync.test.ts`
Expected: FAIL: `Failed to resolve import "./chartSync"`.

- [ ] **Step 4: Implement the sync group, the width hook and the chart.**

`ui/src/lib/chartSync.ts`:
```ts
/** Epoch seconds. */
export interface TimeRange {
  from: number
  to: number
}

/** What a chart exposes to the group; MetricChart adapts lightweight-charts to this. */
export interface SyncMember {
  getRange(): TimeRange | null
  setRange(r: TimeRange): void
  showCrosshairAt(time: number): void
  hideCrosshair(): void
  scrollToRealTime(): void
}

function near(a: TimeRange, b: TimeRange, tolerance: number): boolean {
  return Math.abs(a.from - b.from) <= tolerance && Math.abs(a.to - b.to) <= tolerance
}

/**
 * Links the visible time range and the crosshair of several charts. A user zoom or pan on
 * one chart is applied to the others and reported once through onRangeChange; echoes of
 * that propagation (within the tolerance, about one step) are ignored, so it cannot loop.
 */
export class ChartSyncGroup {
  private readonly members = new Map<string, SyncMember>()
  private readonly onRangeChange: (r: TimeRange) => void
  private last: TimeRange | null = null
  private tolerance = 1
  private dispatchingCrosshair = false

  constructor(onRangeChange: (r: TimeRange) => void) {
    this.onRangeChange = onRangeChange
  }

  register(id: string, member: SyncMember): () => void {
    this.members.set(id, member)
    if (this.last) member.setRange(this.last)
    return () => { this.members.delete(id) }
  }

  setTolerance(seconds: number): void {
    this.tolerance = Math.max(0.001, seconds)
  }

  currentRange(): TimeRange | null {
    return this.last
  }

  /** A chart's visible range changed (user wheel or drag, or the echo of our own setRange). */
  rangeChanged(sourceId: string, r: TimeRange): void {
    if (this.last && near(this.last, r, this.tolerance)) return
    this.last = r
    for (const [id, m] of this.members) {
      if (id === sourceId) continue
      const cur = m.getRange()
      if (!cur || !near(cur, r, this.tolerance)) m.setRange(r)
    }
    this.onRangeChange(r)
  }

  /** A range decided outside the charts (window store, Live, retention clamp). Not reported back. */
  setRange(r: TimeRange): void {
    this.last = r
    for (const m of this.members.values()) {
      const cur = m.getRange()
      if (!cur || !near(cur, r, this.tolerance)) m.setRange(r)
    }
  }

  crosshairMoved(sourceId: string, time: number | null): void {
    if (this.dispatchingCrosshair) return
    this.dispatchingCrosshair = true
    try {
      for (const [id, m] of this.members) {
        if (id === sourceId) continue
        if (time === null) m.hideCrosshair()
        else m.showCrosshairAt(time)
      }
    } finally {
      this.dispatchingCrosshair = false
    }
  }

  scrollToRealTime(): void {
    for (const m of this.members.values()) m.scrollToRealTime()
  }
}
```

`ui/src/hooks/useElementWidth.ts`:
```ts
import { useEffect, useState, type RefObject } from 'react'

/** Content width of an element in px, tracked with a ResizeObserver; 0 before mount. */
export function useElementWidth(ref: RefObject<HTMLElement | null>): number {
  const [width, setWidth] = useState(0)
  useEffect(() => {
    const el = ref.current
    if (!el) return
    setWidth(el.clientWidth)
    const ro = new ResizeObserver(entries => setWidth(Math.round(entries[0].contentRect.width)))
    ro.observe(el)
    return () => ro.disconnect()
  }, [ref])
  return width
}
```

`ui/src/components/telemetry/MetricChart.tsx`:
```tsx
import { useEffect, useRef } from 'react'
import {
  createChart, LineSeries, ColorType, CrosshairMode, LineStyle,
  type IChartApi, type ISeriesApi, type LineData, type WhitespaceData, type UTCTimestamp,
  type LogicalRange, type MouseEventParams, type Time,
} from 'lightweight-charts'
import { TelemetryUnavailableError, type SeriesAgg, type SeriesBucket, type SeriesSpec } from '../../api/telemetry'
import { useSeriesChunks } from '../../hooks/useSeriesChunks'
import { useLiveSeries } from '../../hooks/useLiveSeries'
import { toSeconds } from '../../lib/telemetryStep'
import type { ChartSyncGroup, SyncMember } from '../../lib/chartSync'
import { ErrorMessage } from '../ErrorMessage'
import { cardStyle } from '../../styles/shared'

export interface ChartDef {
  id: string
  title: string
  subtitle: string
  name: string
  /** How a gauge combines several matching series: sum for totals, avg for latencies; none for counters. */
  agg?: SeriesAgg
  format: (value: number, unit: string | null) => string
}

interface Props {
  def: ChartDef
  spec: SeriesSpec
  step: number
  chunks: number[]
  nowSec: number
  live: boolean
  group: ChartSyncGroup
}

type Point = LineData<Time> | WhitespaceData<Time>

const MAIN_COLOR = '#1E5A8A'
const MAX_COLOR = '#A26612'

/** A gap is a whitespace point (time only), never a 0. */
function point(b: SeriesBucket, field: 'value' | 'max'): Point {
  const time = toSeconds(b.t) as UTCTimestamp
  const v = b[field]
  return v === null ? { time } : { time, value: v }
}

const gapBucket = (sec: number): SeriesBucket => ({ t: new Date(sec * 1000).toISOString(), value: null, min: null, max: null })

/**
 * One telemetry chart. Wheel zooms, drag pans, pinch zooms; the visible range and the
 * crosshair are shared through the ChartSyncGroup. Data is a regular grid (gaps are
 * whitespace points), so a logical bar index maps to time as t0 + index × step.
 */
export function MetricChart({ def, spec, step, chunks, nowSec, live, group }: Props) {
  const el = useRef<HTMLDivElement>(null)
  const chartRef = useRef<IChartApi | null>(null)
  const mainRef = useRef<ISeriesApi<'Line'> | null>(null)
  const maxRef = useRef<ISeriesApi<'Line'> | null>(null)
  const memberRef = useRef<SyncMember | null>(null)
  const dataRef = useRef(new Map<number, SeriesBucket>())
  const t0Ref = useRef<number | null>(null)
  const lastTRef = useRef<number | null>(null)
  const applyingRef = useRef(false)
  const stepRef = useRef(step)
  stepRef.current = step

  const { buckets, kind, unit, error } = useSeriesChunks(spec, step, chunks, nowSec)
  const kindRef = useRef(kind)
  kindRef.current = kind
  const unitRef = useRef(unit)
  unitRef.current = unit

  // Create the chart once per (group, chart id).
  useEffect(() => {
    const container = el.current
    if (!container) return
    const chart = createChart(container, {
      autoSize: true,
      layout: { attributionLogo: true, background: { type: ColorType.Solid, color: 'transparent' }, textColor: '#6b6660' },
      crosshair: { mode: CrosshairMode.Normal },
      timeScale: { timeVisible: true, secondsVisible: true, rightOffset: 2, shiftVisibleRangeOnNewBar: true },
      handleScroll: { mouseWheel: false, pressedMouseMove: true, horzTouchDrag: true, vertTouchDrag: false },
      handleScale: { mouseWheel: true, pinch: true, axisPressedMouseMove: true },
    })
    const priceFormat = { type: 'custom' as const, minMove: 0.01, formatter: (p: number) => def.format(p, unitRef.current) }
    const main = chart.addSeries(LineSeries, { color: MAIN_COLOR, lineWidth: 2, priceLineVisible: false, priceFormat })
    const max = chart.addSeries(LineSeries, {
      color: MAX_COLOR, lineWidth: 1, lineStyle: LineStyle.Dotted, priceLineVisible: false, lastValueVisible: false, priceFormat,
    })

    const member: SyncMember = {
      getRange: () => {
        const lr = chart.timeScale().getVisibleLogicalRange()
        const t0 = t0Ref.current
        if (!lr || t0 === null) return null
        return { from: t0 + lr.from * stepRef.current, to: t0 + lr.to * stepRef.current }
      },
      setRange: r => {
        const t0 = t0Ref.current
        if (t0 === null) return
        chart.timeScale().setVisibleLogicalRange({ from: (r.from - t0) / stepRef.current, to: (r.to - t0) / stepRef.current })
      },
      showCrosshairAt: time => {
        const b = dataRef.current.get(time)
        if (b && b.value !== null) chart.setCrosshairPosition(b.value, time as UTCTimestamp, main)
        else chart.clearCrosshairPosition()
      },
      hideCrosshair: () => chart.clearCrosshairPosition(),
      scrollToRealTime: () => chart.timeScale().scrollToRealTime(),
    }
    const onLogical = (lr: LogicalRange | null) => {
      if (!lr || applyingRef.current) return
      const r = member.getRange()
      if (r) group.rangeChanged(def.id, r)
    }
    const onCrosshair = (p: MouseEventParams<Time>) => group.crosshairMoved(def.id, p.time === undefined ? null : Number(p.time))

    chartRef.current = chart
    mainRef.current = main
    maxRef.current = max
    memberRef.current = member
    const unregister = group.register(def.id, member)
    chart.timeScale().subscribeVisibleLogicalRangeChange(onLogical)
    chart.subscribeCrosshairMove(onCrosshair)
    return () => {
      chart.timeScale().unsubscribeVisibleLogicalRangeChange(onLogical)
      chart.unsubscribeCrosshairMove(onCrosshair)
      unregister()
      chart.remove()
      chartRef.current = null
      mainRef.current = null
      maxRef.current = null
      memberRef.current = null
    }
  // def.format is read through unitRef/def at call time; the chart is rebuilt only per id/group
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [group, def.id])

  // Loaded chunks → setData, then restore the shared visible range (zoom unchanged).
  useEffect(() => {
    const main = mainRef.current
    const max = maxRef.current
    const member = memberRef.current
    if (!main || !max || !member) return
    applyingRef.current = true
    dataRef.current = new Map(buckets.map(b => [toSeconds(b.t), b]))
    t0Ref.current = buckets.length > 0 ? toSeconds(buckets[0].t) : null
    lastTRef.current = buckets.length > 0 ? toSeconds(buckets[buckets.length - 1].t) : null
    main.setData(buckets.map(b => point(b, 'value')))
    max.setData(kind === 'GAUGE' ? buckets.map(b => point(b, 'max')) : [])
    const target = group.currentRange()
    if (target) member.setRange(target)
    const raf = requestAnimationFrame(() => requestAnimationFrame(() => { applyingRef.current = false }))
    return () => cancelAnimationFrame(raf)
  }, [buckets, kind, group])

  // Live edge: pushed buckets via series.update(); never touches the zoom.
  useLiveSeries(spec, step, live, incoming => {
    const main = mainRef.current
    const max = maxRef.current
    if (!main || !max) return
    const gauge = kindRef.current === 'GAUGE'
    for (const b of incoming) {
      const t = toSeconds(b.t)
      const last = lastTRef.current
      dataRef.current.set(t, b)
      if (t0Ref.current === null) t0Ref.current = t
      if (last === null || t >= last) {
        if (last !== null) {
          for (let x = last + stepRef.current; x < t; x += stepRef.current) {
            dataRef.current.set(x, gapBucket(x))
            main.update({ time: x as UTCTimestamp })
            if (gauge) max.update({ time: x as UTCTimestamp })
          }
        }
        main.update(point(b, 'value'))
        if (gauge) max.update(point(b, 'max'))
        lastTRef.current = t
      } else {
        const all = [...dataRef.current.entries()].sort((a, c) => a[0] - c[0]).map(([, x]) => x)
        main.setData(all.map(x => point(x, 'value')))
        if (gauge) max.setData(all.map(x => point(x, 'max')))
      }
    }
  })

  return (
    <div style={{ ...cardStyle, padding: 12 }} data-testid={`metric-chart-${def.id}`}>
      <div style={{ display: 'flex', alignItems: 'baseline', gap: 8, marginBottom: 6 }}>
        <h3 style={{ margin: 0, fontSize: 'var(--type-body-size)', fontWeight: 600 }}>{def.title}</h3>
        <span style={{ fontSize: 'var(--type-caption-size)', color: 'var(--ink-tertiary)' }}>
          {def.subtitle}{unit ? ` · ${unit}` : ''}
        </span>
        {kind === null && buckets.length > 0 && (
          <span style={{ marginLeft: 'auto', fontSize: 'var(--type-caption-size)', color: 'var(--ink-tertiary)' }}>
            no data in this window
          </span>
        )}
      </div>
      {error && !(error instanceof TelemetryUnavailableError) && <ErrorMessage message={error.message} />}
      <div ref={el} style={{ height: 200, width: '100%' }} />
    </div>
  )
}
```

- [ ] **Step 5: Move the old page and write the new one.**

Run: `git mv ui/src/routes/metrics/index.tsx ui/src/routes/metrics/prometheus.tsx`. In `prometheus.tsx`, replace
```tsx
export const Route = createFileRoute('/metrics/')({ component: MetricsPage })
```
with
```tsx
// Instant Prometheus-text view, kept alongside the telemetry charts until sub-project 5.
export const Route = createFileRoute('/metrics/prometheus')({ component: MetricsPage })
```

Create `ui/src/routes/metrics/index.tsx`:
```tsx
import { createFileRoute, Link } from '@tanstack/react-router'
import { useEffect, useMemo, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { topicsApi } from '../../api/client'
import { Layout } from '../../components/Layout'
import { TimeWindowBar } from '../../components/TimeWindowBar'
import { TelemetryUnavailableBanner } from '../../components/TelemetryUnavailableBanner'
import { MetricChart, type ChartDef } from '../../components/telemetry/MetricChart'
import { ChartSyncGroup, type TimeRange } from '../../lib/chartSync'
import { chooseStep, chunksFor, formatStep, RETENTION_SECONDS } from '../../lib/telemetryStep'
import { setLiveSpan, setWindow, timeWindowStore, useTimeWindow } from '../../stores/timeWindow'
import { useElementWidth } from '../../hooks/useElementWidth'
import { MetricsStreamProvider } from '../../hooks/useMetricsStream'
import { pageTitle } from '../../styles/shared'

export const Route = createFileRoute('/metrics/')({ component: TelemetryMetricsPage })

const withUnit = (digits: number) => (v: number, unit: string | null) => `${v.toFixed(digits)}${unit ? ` ${unit}` : ''}`

// All charts share the page's single multiplexed metrics stream (MetricsStreamProvider).
const CHARTS: ChartDef[] = [
  { id: 'written', title: 'Records written', subtitle: 'per second', name: 'joxette.messages.written', format: v => `${v.toFixed(1)}/s` },
  { id: 'consumed', title: 'Records consumed', subtitle: 'per second', name: 'joxette.messages.consumed', format: v => `${v.toFixed(1)}/s` },
  { id: 'lag', title: 'Consumer lag', subtitle: 'sum across nodes · max dotted', name: 'joxette.consumer.lag', agg: 'sum', format: v => Math.round(v).toLocaleString() },
  { id: 'depth', title: 'Write channel depth', subtitle: 'sum across nodes · max dotted', name: 'joxette.write.channel.depth', agg: 'sum', format: v => v.toFixed(0) },
  { id: 'write', title: 'Write latency', subtitle: 'mean per batch', name: 'joxette.write', agg: 'avg', format: withUnit(1) },
  { id: 'batch', title: 'Batch latency', subtitle: 'mean per coalesced batch', name: 'joxette.batch', agg: 'avg', format: withUnit(1) },
]

function TelemetryMetricsPage() {
  const win = useTimeWindow()
  const [topic, setTopic] = useState('')
  const topics = useQuery({ queryKey: ['topics'], queryFn: topicsApi.list })
  const gridRef = useRef<HTMLDivElement>(null)
  const width = useElementWidth(gridRef)
  const [visible, setVisible] = useState<TimeRange>(() => ({ from: win.from / 1000, to: win.to / 1000 }))

  const step = chooseStep(visible.to - visible.from, width > 0 ? width : 1000)
  const stepRef = useRef(step)
  stepRef.current = step
  const nowSec = Math.floor(Date.now() / 1000)
  const chunks = useMemo(() => chunksFor(visible.from, visible.to, step, nowSec),
    // nowSec only matters when it crosses a chunk boundary
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [visible.from, visible.to, step, Math.floor(nowSec / (step * 500))])

  // User zoom/pan on any chart → visible range → step, chunks and the shared window.
  const debounce = useRef<number | undefined>(undefined)
  const group = useMemo(() => new ChartSyncGroup(r => {
    window.clearTimeout(debounce.current)
    debounce.current = window.setTimeout(() => {
      let range = r
      if (range.to - range.from > RETENTION_SECONDS) {
        range = { from: range.to - RETENTION_SECONDS, to: range.to }
        group.setRange(range)
      }
      setVisible(range)
      const atRightEdge = range.to >= Date.now() / 1000 - 2 * stepRef.current
      if (timeWindowStore.state.live && atRightEdge) setLiveSpan((range.to - range.from) * 1000)
      else setWindow(range.from * 1000, range.to * 1000)   // scrolling back unpins
    }, 150)
  // the group lives for the page; everything it reads is a ref or a module store
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }), [])

  useEffect(() => { group.setTolerance(2 * step + 1) }, [group, step])

  // Window store (URL, presets, Live) → charts.
  const storeKey = win.live ? `live:${win.spanMs}` : `${win.from}-${win.to}`
  useEffect(() => {
    const now = Date.now()
    const next = win.live
      ? { from: (now - win.spanMs) / 1000, to: now / 1000 }
      : { from: win.from / 1000, to: win.to / 1000 }
    const cur = group.currentRange()
    const tol = 2 * stepRef.current + 1
    if (cur && Math.abs(cur.from - next.from) <= tol && Math.abs(cur.to - next.to) <= tol) return
    setVisible(next)
    group.setRange(next)
    if (win.live) group.scrollToRealTime()
  // storeKey summarises the window
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [storeKey, group])

  return (
    <Layout>
      <div style={{ display: 'flex', alignItems: 'center', gap: 12, marginBottom: 12, flexWrap: 'wrap' }}>
        <h1 style={pageTitle}>Metrics</h1>
        <span data-testid="metrics-step" style={{ fontFamily: 'var(--font-mono)', fontSize: 'var(--type-caption-size)', color: 'var(--ink-tertiary)' }}>
          step {formatStep(step)}
        </span>
        <label style={{ fontSize: 'var(--type-caption-size)', color: 'var(--ink-secondary)', display: 'flex', gap: 6, alignItems: 'center' }}>
          Topic
          <select aria-label="Topic" value={topic} onChange={e => setTopic(e.target.value)}>
            <option value="">All topics</option>
            {(topics.data ?? []).map(t => <option key={t.topic} value={t.topic}>{t.topic}</option>)}
          </select>
        </label>
        <Link to="/metrics/prometheus" style={{ marginLeft: 'auto', fontSize: 'var(--type-caption-size)' }}>
          Instant view (Prometheus)
        </Link>
      </div>
      <TimeWindowBar onLive={() => group.scrollToRealTime()} />
      <TelemetryUnavailableBanner />
      <MetricsStreamProvider live={win.live}>
        <div ref={gridRef} style={{ display: 'grid', gridTemplateColumns: '1fr', gap: 16 }}>
          {CHARTS.map(def => (
            <MetricChart
              key={`${def.id}|${topic}`}
              def={def}
              spec={{ name: def.name, tags: topic ? { topic } : {}, agg: def.agg }}
              step={step}
              chunks={chunks}
              nowSec={nowSec}
              live={win.live}
              group={group}
            />
          ))}
        </div>
      </MetricsStreamProvider>
    </Layout>
  )
}
```

- [ ] **Step 6: Run the test, regenerate the route tree and build.**
Run: `cd ui && pnpm exec vitest run src/lib/chartSync.test.ts && pnpm build`
Expected: the tests PASS, and the build succeeds. `git diff --stat src/routeTree.gen.ts` shows `/metrics/prometheus` added.

- [ ] **Step 7: Commit.**
```bash
git add ui/package.json ui/pnpm-lock.yaml ui/src/lib/chartSync.ts ui/src/lib/chartSync.test.ts \
  ui/src/hooks/useElementWidth.ts ui/src/components/telemetry/MetricChart.tsx \
  ui/src/routes/metrics/index.tsx ui/src/routes/metrics/prometheus.tsx ui/src/routeTree.gen.ts
git commit -m "UI: lightweight-charts /metrics with linked zoom, pan, crosshair and live pinning

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 5: Trace list and trace waterfall

**Files:**
- Create: `ui/src/lib/traceLayout.ts`, `ui/src/hooks/useTraces.ts`, `ui/src/components/telemetry/TraceWaterfall.tsx`, `ui/src/components/telemetry/TraceLinkCell.tsx`, `ui/src/routes/traces/index.tsx`, `ui/src/routes/traces/$traceId.tsx`
- Modify: `ui/src/components/Layout.tsx`, `ui/src/routeTree.gen.ts` (regenerated)
- Test: `ui/src/lib/traceLayout.test.ts`, `ui/src/hooks/useTraces.test.tsx`

**Interfaces:**
- Consumes: `telemetryApi.trace/traces`, `TraceView`, `SpanNode`, `TraceSummary` (Task 1); `ResolvedWindow`, `useTimeWindow`, `TimeWindowBar` (Task 2).
- Produces:
  - `WaterfallRow {span, depth, leftPct, widthPct}`, `flattenTrace(view)`, `formatDuration(nanos)`.
  - `useTrace(traceId)` and `useTraceList(win, name?)`. The list query key is `['telemetry','traces', <window>, name]`, and a live window refetches every 15 s.
  - `<TraceWaterfall view />` and `<TraceLinkCell traceId />`.
  - The routes `/traces` and `/traces/$traceId`, and a "Traces" nav link (`g x`).

- [ ] **Step 1: Write the failing tests.**

`ui/src/lib/traceLayout.test.ts`:
```ts
import { describe, it, expect } from 'vitest'
import { flattenTrace, formatDuration } from './traceLayout'
import type { SpanNode, TraceView } from '../api/telemetry'

const span = (id: string, offset: number, duration: number, children: SpanNode[] = []): SpanNode => ({
  spanId: id, parentSpanId: null, name: id, instanceId: 'h:1', kind: 'INTERNAL', status: 'OK', statusMessage: null,
  startTime: '2026-12-05T10:00:00Z', startOffsetNanos: offset, durationNanos: duration, attributes: {}, events: [], children,
})

describe('flattenTrace', () => {
  it('lists spans depth-first with offsets and widths as a share of the trace', () => {
    const view: TraceView = {
      traceId: 't', startTime: '2026-12-05T10:00:00Z', durationNanos: 10_000_000, spanCount: 3, truncated: false,
      roots: [span('batch', 0, 10_000_000, [span('route', 1_000_000, 2_000_000), span('write', 6_000_000, 3_000_000)])],
    }

    const rows = flattenTrace(view)

    expect(rows.map(r => [r.span.name, r.depth])).toEqual([['batch', 0], ['route', 1], ['write', 1]])
    expect(rows[2].leftPct).toBeCloseTo(60)
    expect(rows[2].widthPct).toBeCloseTo(30)
  })

  it('gives zero-length spans a visible minimum width', () => {
    const view: TraceView = { traceId: 't', startTime: '', durationNanos: 1000, spanCount: 1, truncated: false, roots: [span('x', 0, 0)] }
    expect(flattenTrace(view)[0].widthPct).toBeGreaterThan(0)
  })
})

describe('formatDuration', () => {
  it.each([[850, '850 ns'], [12_300, '12.3 µs'], [4_560_000, '4.56 ms'], [2_500_000_000, '2.50 s']])(
    '%i ns → %s', (nanos, label) => expect(formatDuration(nanos)).toBe(label))
})
```

`ui/src/hooks/useTraces.test.tsx`:
```tsx
// @vitest-environment jsdom
import { describe, it, expect, vi, afterEach } from 'vitest'
import { renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { telemetryApi, type TraceView } from '../api/telemetry'
import { useTrace, useTraceList } from './useTraces'

function wrapper() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>
}

afterEach(() => { vi.restoreAllMocks() })

describe('trace hooks', () => {
  it('useTrace loads one trace', async () => {
    const view: TraceView = { traceId: 'abc', startTime: '', durationNanos: 1, spanCount: 0, truncated: false, roots: [] }
    const spy = vi.spyOn(telemetryApi, 'trace').mockResolvedValue(view)

    const { result } = renderHook(() => useTrace('abc'), { wrapper: wrapper() })

    await waitFor(() => expect(result.current.data).toEqual(view))
    expect(spy).toHaveBeenCalledWith('abc')
  })

  it('useTraceList asks for the past window as given', async () => {
    const spy = vi.spyOn(telemetryApi, 'traces').mockResolvedValue([])

    renderHook(() => useTraceList({ live: false, from: 1000, to: 5000, spanMs: 4000 }, 'joxette.compaction'), { wrapper: wrapper() })

    await waitFor(() => expect(spy).toHaveBeenCalledWith(1000, 5000, 'joxette.compaction'))
  })

  it('useTraceList asks a live window for the span ending now', async () => {
    vi.spyOn(Date, 'now').mockReturnValue(1_000_000)
    const spy = vi.spyOn(telemetryApi, 'traces').mockResolvedValue([])

    renderHook(() => useTraceList({ live: true, from: 0, to: 0, spanMs: 60_000 }), { wrapper: wrapper() })

    await waitFor(() => expect(spy).toHaveBeenCalledWith(940_000, 1_000_000, undefined))
  })
})
```

- [ ] **Step 2: Run them and see them fail.**
Run: `cd ui && pnpm exec vitest run src/lib/traceLayout.test.ts src/hooks/useTraces.test.tsx`
Expected: FAIL: unresolved imports `./traceLayout` and `./useTraces`.

- [ ] **Step 3: Implement.**

`ui/src/lib/traceLayout.ts`:
```ts
import type { SpanNode, TraceView } from '../api/telemetry'

export interface WaterfallRow {
  span: SpanNode
  depth: number
  leftPct: number
  widthPct: number
}

const MIN_WIDTH_PCT = 0.2

/** Depth-first rows with bar offsets and widths as a percentage of the trace duration. */
export function flattenTrace(view: TraceView): WaterfallRow[] {
  const total = Math.max(1, view.durationNanos)
  const rows: WaterfallRow[] = []
  const visit = (span: SpanNode, depth: number) => {
    rows.push({
      span,
      depth,
      leftPct: (span.startOffsetNanos / total) * 100,
      widthPct: Math.max(MIN_WIDTH_PCT, (span.durationNanos / total) * 100),
    })
    span.children.forEach(c => visit(c, depth + 1))
  }
  view.roots.forEach(r => visit(r, 0))
  return rows
}

export function formatDuration(nanos: number): string {
  if (nanos < 1_000) return `${nanos} ns`
  if (nanos < 1_000_000) return `${(nanos / 1_000).toFixed(1)} µs`
  if (nanos < 1_000_000_000) return `${(nanos / 1_000_000).toFixed(2)} ms`
  return `${(nanos / 1_000_000_000).toFixed(2)} s`
}
```

`ui/src/hooks/useTraces.ts`:
```ts
import { useQuery } from '@tanstack/react-query'
import { telemetryApi } from '../api/telemetry'
import type { ResolvedWindow } from '../stores/timeWindow'

export function useTrace(traceId: string) {
  return useQuery({
    queryKey: ['telemetry', 'trace', traceId],
    queryFn: () => telemetryApi.trace(traceId),
    staleTime: 60_000,
    retry: false,
  })
}

/** Root spans in the shared window; a live window is re-read every 15 s. */
export function useTraceList(win: ResolvedWindow, name?: string) {
  return useQuery({
    queryKey: ['telemetry', 'traces', win.live ? `live:${win.spanMs}` : `${win.from}-${win.to}`, name ?? ''],
    queryFn: () => {
      if (!win.live) return telemetryApi.traces(win.from, win.to, name)
      const now = Date.now()
      return telemetryApi.traces(now - win.spanMs, now, name)
    },
    refetchInterval: win.live ? 15_000 : false,
    staleTime: win.live ? 10_000 : Infinity,
    retry: false,
  })
}
```

`ui/src/components/telemetry/TraceLinkCell.tsx`:
```tsx
import { Link } from '@tanstack/react-router'

export function TraceLinkCell({ traceId }: { traceId: string | null }) {
  if (!traceId) return <span style={{ color: 'var(--ink-tertiary)' }}>—</span>
  return (
    <Link to="/traces/$traceId" params={{ traceId }} style={{ fontFamily: 'var(--font-mono)', fontSize: 12 }}>
      {traceId.slice(0, 8)}…
    </Link>
  )
}
```

`ui/src/components/telemetry/TraceWaterfall.tsx`:
```tsx
import { useMemo, useState } from 'react'
import type { SpanNode, TraceView } from '../../api/telemetry'
import { flattenTrace, formatDuration } from '../../lib/traceLayout'
import { cardStyle, tdStyle, thStyle } from '../../styles/shared'

function SpanDetails({ span }: { span: SpanNode }) {
  const entries = Object.entries(span.attributes)
  return (
    <div style={{ ...cardStyle, marginTop: 16 }} data-testid="span-details">
      <h3 style={{ margin: '0 0 8px', fontSize: 'var(--type-body-size)' }}>
        {span.name} <span style={{ color: 'var(--ink-tertiary)', fontWeight: 400 }}>· {formatDuration(span.durationNanos)} · {span.status}</span>
      </h3>
      {span.statusMessage && <p style={{ color: 'var(--signal-error)', fontFamily: 'var(--font-mono)', fontSize: 12 }}>{span.statusMessage}</p>}
      <table style={{ width: '100%', borderCollapse: 'collapse' }} aria-label="Span attributes">
        <thead><tr><th style={thStyle}>Attribute</th><th style={thStyle}>Value</th></tr></thead>
        <tbody>
          <tr><td style={tdStyle}>span id</td><td style={{ ...tdStyle, fontFamily: 'var(--font-mono)' }}>{span.spanId}</td></tr>
          <tr><td style={tdStyle}>instance</td><td style={{ ...tdStyle, fontFamily: 'var(--font-mono)' }}>{span.instanceId ?? '—'}</td></tr>
          {entries.map(([k, v]) => (
            <tr key={k}>
              <td style={tdStyle}>{k}</td>
              <td style={{ ...tdStyle, fontFamily: 'var(--font-mono)' }}>{typeof v === 'string' ? v : JSON.stringify(v)}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {span.events.length > 0 && (
        <pre style={{ fontSize: 12, marginTop: 8, whiteSpace: 'pre-wrap' }}>{JSON.stringify(span.events, null, 2)}</pre>
      )}
    </div>
  )
}

export function TraceWaterfall({ view }: { view: TraceView }) {
  const rows = useMemo(() => flattenTrace(view), [view])
  const [selected, setSelected] = useState<string | null>(rows[0]?.span.spanId ?? null)
  const selectedSpan = rows.find(r => r.span.spanId === selected)?.span ?? null

  return (
    <div>
      <p style={{ fontSize: 'var(--type-caption-size)', color: 'var(--ink-secondary)' }}>
        {view.spanCount} spans · {formatDuration(view.durationNanos)} · started {new Date(view.startTime).toLocaleString()}
        {view.truncated && ' · truncated at 10,000 spans'}
      </p>
      <div role="list" aria-label="Trace waterfall" style={{ ...cardStyle, padding: 8 }}>
        {rows.map(r => (
          <button
            key={r.span.spanId}
            role="listitem"
            type="button"
            onClick={() => setSelected(r.span.spanId)}
            style={{
              display: 'grid', gridTemplateColumns: 'minmax(220px, 32%) 1fr', alignItems: 'center', width: '100%',
              background: r.span.spanId === selected ? 'var(--surface-sunken)' : 'none', border: 'none',
              padding: '3px 4px', cursor: 'pointer', textAlign: 'left', fontFamily: 'var(--font-body)',
            }}
          >
            <span style={{ paddingLeft: r.depth * 14, fontSize: 12, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
              {r.span.name}
              <span style={{ color: 'var(--ink-tertiary)', marginLeft: 6, fontFamily: 'var(--font-mono)', fontSize: 11 }}>{r.span.instanceId}</span>
            </span>
            <span style={{ position: 'relative', height: 14 }}>
              <span
                title={formatDuration(r.span.durationNanos)}
                style={{
                  position: 'absolute', left: `${r.leftPct}%`, width: `${r.widthPct}%`, top: 3, height: 8, borderRadius: 2,
                  background: r.span.status === 'ERROR' ? 'var(--signal-error)' : 'var(--accent)',
                }}
              />
            </span>
          </button>
        ))}
      </div>
      {selectedSpan && <SpanDetails span={selectedSpan} />}
    </div>
  )
}
```

`ui/src/routes/traces/index.tsx`:
```tsx
import { createFileRoute, Link } from '@tanstack/react-router'
import { useState } from 'react'
import { Layout } from '../../components/Layout'
import { LoadingSpinner } from '../../components/LoadingSpinner'
import { ErrorMessage } from '../../components/ErrorMessage'
import { TimeWindowBar } from '../../components/TimeWindowBar'
import { TelemetryUnavailableBanner } from '../../components/TelemetryUnavailableBanner'
import { TelemetryUnavailableError } from '../../api/telemetry'
import { useTraceList } from '../../hooks/useTraces'
import { formatDuration } from '../../lib/traceLayout'
import { useTimeWindow } from '../../stores/timeWindow'
import { pageTitle, tableStyle, tdStyle, thStyle } from '../../styles/shared'

export const Route = createFileRoute('/traces/')({ component: TracesPage })

const NAMES = ['', 'joxette.batch', 'joxette.compaction', 'joxette.retention', 'joxette.reconciliation']

function TracesPage() {
  const win = useTimeWindow()
  const [name, setName] = useState('')
  const traces = useTraceList(win, name || undefined)
  const error = traces.error as Error | null

  return (
    <Layout>
      <div style={{ display: 'flex', alignItems: 'center', gap: 12, marginBottom: 12 }}>
        <h1 style={pageTitle}>Traces</h1>
        <select aria-label="Span name" value={name} onChange={e => setName(e.target.value)}>
          {NAMES.map(n => <option key={n} value={n}>{n || 'All root spans'}</option>)}
        </select>
      </div>
      <TimeWindowBar />
      <TelemetryUnavailableBanner />
      {traces.isLoading && <LoadingSpinner />}
      {error && !(error instanceof TelemetryUnavailableError) && <ErrorMessage message={error.message} />}
      {traces.data && (
        <div style={tableStyle}>
          <table aria-label="Traces in window" style={{ width: '100%', borderCollapse: 'collapse' }}>
            <thead>
              <tr>
                <th style={thStyle}>Started</th><th style={thStyle}>Name</th><th style={thStyle}>Instance</th>
                <th style={thStyle}>Duration</th><th style={thStyle}>Status</th>
              </tr>
            </thead>
            <tbody>
              {traces.data.map(t => (
                <tr key={t.traceId}>
                  <td style={{ ...tdStyle, fontFamily: 'var(--font-mono)' }}>
                    <Link to="/traces/$traceId" params={{ traceId: t.traceId }}>{new Date(t.startTime).toLocaleString()}</Link>
                  </td>
                  <td style={tdStyle}>{t.name}</td>
                  <td style={{ ...tdStyle, fontFamily: 'var(--font-mono)' }}>{t.instanceId ?? '—'}</td>
                  <td style={tdStyle}>{formatDuration(t.durationNanos)}</td>
                  <td style={tdStyle}>
                    <span className={`jx-badge ${t.status === 'ERROR' ? 'jx-badge-error' : 'jx-badge-success'}`}>{t.status}</span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {traces.data.length === 0 && (
            <p style={{ padding: '12px 16px', color: 'var(--ink-tertiary)' }}>No traces in this window.</p>
          )}
        </div>
      )}
    </Layout>
  )
}
```

`ui/src/routes/traces/$traceId.tsx`:
```tsx
import { createFileRoute, Link } from '@tanstack/react-router'
import { Layout } from '../../components/Layout'
import { LoadingSpinner } from '../../components/LoadingSpinner'
import { ErrorMessage } from '../../components/ErrorMessage'
import { TelemetryUnavailableBanner } from '../../components/TelemetryUnavailableBanner'
import { TraceWaterfall } from '../../components/telemetry/TraceWaterfall'
import { TelemetryUnavailableError } from '../../api/telemetry'
import { useTrace } from '../../hooks/useTraces'
import { pageTitle } from '../../styles/shared'

export const Route = createFileRoute('/traces/$traceId')({ component: TracePage })

function TracePage() {
  const { traceId } = Route.useParams()
  const trace = useTrace(traceId)
  const error = trace.error as Error | null
  return (
    <Layout>
      <Link to="/traces" style={{ fontSize: 'var(--type-caption-size)' }}>← Traces</Link>
      <h1 style={pageTitle}>Trace <code style={{ fontSize: '0.7em' }}>{traceId}</code></h1>
      <TelemetryUnavailableBanner />
      {trace.isLoading && <LoadingSpinner />}
      {error && !(error instanceof TelemetryUnavailableError) && <ErrorMessage message={error.message} />}
      {trace.data && <TraceWaterfall view={trace.data} />}
    </Layout>
  )
}
```

In `ui/src/components/Layout.tsx`, add the nav entry after the Metrics one:
```ts
  { to: '/traces',     label: 'Traces',     shortcut: 'g x' },
```
and the hotkey after the `['G', 'P']` line:
```ts
    { sequence: ['G', 'X'], callback: () => { void navigate({ to: '/traces' }) } },
```

- [ ] **Step 4: Run the tests and build.**
Run: `cd ui && pnpm exec vitest run src/lib/traceLayout.test.ts src/hooks/useTraces.test.tsx && pnpm build`
Expected: the tests PASS, the build succeeds, and `src/routeTree.gen.ts` gains `/traces/` and `/traces/$traceId`.

- [ ] **Step 5: Commit.**
```bash
git add ui/src/lib/traceLayout.ts ui/src/lib/traceLayout.test.ts ui/src/hooks/useTraces.ts ui/src/hooks/useTraces.test.tsx \
  ui/src/components/telemetry/TraceWaterfall.tsx ui/src/components/telemetry/TraceLinkCell.tsx \
  ui/src/routes/traces/index.tsx 'ui/src/routes/traces/$traceId.tsx' ui/src/components/Layout.tsx ui/src/routeTree.gen.ts
git commit -m "UI: trace list in the shared window and trace waterfall view

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 6: History lists filtered to the window, linked to traces

Until sub-project 5 the history endpoints still return history-table rows with a numeric `id`. Maintenance spans carry that id as `joxette.run.id`, which reaches the UI as `TraceSummary.runId`, so a history row links to its trace by run id.

**Files:**
- Create: `ui/src/hooks/useWindowedHistory.ts`
- Modify: `ui/src/routes/compaction/index.tsx`, `ui/src/routes/retention/index.tsx`, `ui/src/routes/reconciliation/index.tsx`
- Test: `ui/src/hooks/useWindowedHistory.test.tsx`

**Interfaces:**
- Consumes: `useTraceList` (Task 5), `useTimeWindow`, `TimeWindowBar` (Task 2), `TraceLinkCell` (Task 5).
- Produces:
  - `filterToWindow(rows, fromMs, toMs)` and `traceIdsByRunId(summaries)`;
  - `useWindowedHistory(rows, spanName)` → `{rows, traceIdFor(id)}`.

- [ ] **Step 1: Write the failing test.** `ui/src/hooks/useWindowedHistory.test.tsx`:
```tsx
// @vitest-environment jsdom
import { describe, it, expect, vi, afterEach, beforeEach } from 'vitest'
import { renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { telemetryApi, type TraceSummary } from '../api/telemetry'
import { filterToWindow, traceIdsByRunId, useWindowedHistory } from './useWindowedHistory'
import { setWindow, goLive } from '../stores/timeWindow'

const T = (iso: string) => Date.parse(iso)
const rows = [
  { id: 1, startedAt: '2026-12-05T09:59:00Z' },
  { id: 2, startedAt: '2026-12-05T10:30:00Z' },
  { id: 3, startedAt: '2026-12-05T11:00:01Z' },
]
const summary = (traceId: string, runId: number | null): TraceSummary =>
  ({ traceId, name: 'joxette.compaction', instanceId: 'h:1', status: 'OK', startTime: '', durationNanos: 1, runId })

function wrapper() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>
}

beforeEach(() => goLive())
afterEach(() => { vi.restoreAllMocks() })

describe('windowed history', () => {
  it('keeps rows that started inside the window', () => {
    expect(filterToWindow(rows, T('2026-12-05T10:00:00Z'), T('2026-12-05T11:00:00Z')).map(r => r.id)).toEqual([2])
  })

  it('maps run ids to trace ids, skipping spans without one', () => {
    expect(traceIdsByRunId([summary('a', 7), summary('b', null)])).toEqual(new Map([[7, 'a']]))
  })

  it('filters to the shared window and links rows through joxette.run.id', async () => {
    setWindow(T('2026-12-05T10:00:00Z'), T('2026-12-05T11:00:00Z'))
    const spy = vi.spyOn(telemetryApi, 'traces').mockResolvedValue([summary('trace-2', 2)])

    const { result } = renderHook(() => useWindowedHistory(rows, 'joxette.compaction'), { wrapper: wrapper() })

    expect(result.current.rows.map(r => r.id)).toEqual([2])
    await waitFor(() => expect(result.current.traceIdFor(2)).toBe('trace-2'))
    expect(result.current.traceIdFor(1)).toBeNull()
    expect(spy).toHaveBeenCalledWith(T('2026-12-05T10:00:00Z'), T('2026-12-05T11:00:00Z'), 'joxette.compaction')
  })
})
```

- [ ] **Step 2: Run it and see it fail.**
Run: `cd ui && pnpm exec vitest run src/hooks/useWindowedHistory.test.tsx`
Expected: FAIL: `Failed to resolve import "./useWindowedHistory"`.

- [ ] **Step 3: Implement the hook.** `ui/src/hooks/useWindowedHistory.ts`:
```ts
import { useMemo } from 'react'
import type { TraceSummary } from '../api/telemetry'
import { useTimeWindow } from '../stores/timeWindow'
import { useTraceList } from './useTraces'

export function filterToWindow<T extends { startedAt: string }>(rows: T[], fromMs: number, toMs: number): T[] {
  return rows.filter(r => {
    const t = Date.parse(r.startedAt)
    return t >= fromMs && t <= toMs
  })
}

export function traceIdsByRunId(summaries: TraceSummary[]): Map<number, string> {
  const out = new Map<number, string>()
  for (const s of summaries) if (s.runId !== null) out.set(s.runId, s.traceId)
  return out
}

/**
 * History-table rows that started inside the shared window, plus a link to each run's trace.
 * Until sub-project 5 rows carry the history id, which maintenance spans repeat as joxette.run.id.
 */
export function useWindowedHistory<T extends { id: number; startedAt: string }>(rows: T[] | undefined, spanName: string) {
  const win = useTimeWindow()
  const traces = useTraceList(win, spanName)
  const byRunId = useMemo(() => traceIdsByRunId(traces.data ?? []), [traces.data])
  return {
    rows: filterToWindow(rows ?? [], win.from, win.to),
    traceIdFor: (id: number): string | null => byRunId.get(id) ?? null,
  }
}
```

- [ ] **Step 4: Wire the three history pages.** Apply the same five edits to each page, substituting per page:
- `compaction`: `<api>` is `compactionApi`, `<span>` is `joxette.compaction`;
- `retention`: `<api>` is `retentionApi`, `<span>` is `joxette.retention`;
- `reconciliation`: `<api>` is `reconciliationApi`, `<span>` is `joxette.reconciliation`.

1. After the line `import { Layout } from '../../components/Layout'`, add:
```ts
import { TimeWindowBar } from '../../components/TimeWindowBar'
import { TraceLinkCell } from '../../components/telemetry/TraceLinkCell'
import { useWindowedHistory } from '../../hooks/useWindowedHistory'
```
2. Replace `queryFn: () => <api>.getHistory(20),` with `queryFn: () => <api>.getHistory(200),`. Directly after that `useQuery({...})` call's closing `})`, add:
```ts
  const history = useWindowedHistory(historyQuery.data, '<span>')
```
3. Replace
```ts
    colHelper.accessor('id', { header: 'ID' }),
```
with
```ts
    colHelper.accessor('id', {
      header: 'ID · Trace',
      cell: i => <span style={{ display: 'inline-flex', gap: 8 }}>{i.getValue()} <TraceLinkCell traceId={history.traceIdFor(i.getValue())} /></span>,
    }),
```
4. Replace `const table = useTable({ features, columns, data: historyQuery.data ?? [] })` with `const table = useTable({ features, columns, data: history.rows })`.
5. Replace
```tsx
      <h2 style={{ ...subheading, margin: '0 0 12px' }}>History (last 20)</h2>
```
with
```tsx
      <TimeWindowBar />
      <h2 style={{ ...subheading, margin: '0 0 12px' }}>History in window ({history.rows.length})</h2>
```

In `retention/index.tsx` and `reconciliation/index.tsx` only, also replace `{(historyQuery.data ?? []).length === 0 && (` with `{history.rows.length === 0 && (`.

- [ ] **Step 5: Run the tests and build.**
Run: `cd ui && pnpm exec vitest run src/hooks/useWindowedHistory.test.tsx && pnpm build`
Expected: the tests PASS, and the build succeeds.

- [ ] **Step 6: Commit.**
```bash
git add ui/src/hooks/useWindowedHistory.ts ui/src/hooks/useWindowedHistory.test.tsx \
  ui/src/routes/compaction/index.tsx ui/src/routes/retention/index.tsx ui/src/routes/reconciliation/index.tsx
git commit -m "UI: history lists follow the shared window and link to their traces

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 7: Telemetry flow map (live stream or a past window)

**Files:**
- Create: `ui/src/lib/flowLayout.ts`, `ui/src/hooks/useTelemetryFlow.ts`, `ui/src/components/telemetry/TelemetryFlowMap.tsx`
- Modify: `ui/src/routes/cluster/index.tsx`
- Test: `ui/src/lib/flowLayout.test.ts`, `ui/src/hooks/useTelemetryFlow.test.tsx`

**Interfaces:**
- Consumes:
  - `telemetryApi.flow/flowStreamUrl` and `FlowGraph` (Task 1); `useTelemetryStream` (Task 3); `useTimeWindow`, `goLive`, `ResolvedWindow` and `TimeWindowBar` (Task 2).
  - From `ClusterFlowMap.tsx`: `ParticleEdge`, `ParticleContext`, `makeParticleStore`, `useAnimationLoop`, `type ParticleStore`, `type ParticleEdgeData`, and the style constants `nodeBase`, `nodeHeader`, `nodeTitle`, `jobTypeLabel`, `handleStyle`.
- Produces:
  - `COLUMN_X`, `ROW_GAP`, `TelemetryNodeData`, `buildFlowElements(graph, live)` → `{nodes, edges, particleRates}`, `formatRate(r)`;
  - `useTelemetryFlow(win)` → `{graph, live, connected, error}`;
  - `<TelemetryFlowMap />`, which shows the past-window banner `Showing <from>–<to> · back to live` (`data-testid="flow-past-banner"`).

- [ ] **Step 1: Write the failing tests.**

`ui/src/lib/flowLayout.test.ts`:
```ts
import { describe, it, expect } from 'vitest'
import { buildFlowElements, COLUMN_X, ROW_GAP, formatRate } from './flowLayout'
import type { FlowGraph } from '../api/telemetry'

const graph: FlowGraph = {
  from: '', to: '',
  nodes: [
    { id: 'instance:h:1', kind: 'instance', label: 'h:1' },
    { id: 'table:entity_order', kind: 'table', label: 'entity_order' },
    { id: 'table:general_orders', kind: 'table', label: 'general_orders' },
    { id: 'topic:audit', kind: 'topic', label: 'audit' },
    { id: 'topic:orders', kind: 'topic', label: 'orders' },
  ],
  edges: [
    { id: 'instance:h:1->topic:audit', source: 'instance:h:1', target: 'topic:audit', recordsPerSec: 0 },
    { id: 'instance:h:1->topic:orders', source: 'instance:h:1', target: 'topic:orders', recordsPerSec: 12.5 },
    { id: 'topic:orders->table:entity_order', source: 'topic:orders', target: 'table:entity_order', recordsPerSec: null },
    { id: 'topic:orders->table:general_orders', source: 'topic:orders', target: 'table:general_orders', recordsPerSec: null },
  ],
}

describe('buildFlowElements', () => {
  it('lays nodes out in instance, topic and table columns', () => {
    const { nodes } = buildFlowElements(graph, true)
    const pos = Object.fromEntries(nodes.map(n => [n.id, n.position]))
    expect(pos['instance:h:1']).toEqual({ x: COLUMN_X.instance, y: 0 })
    expect(pos['topic:audit']).toEqual({ x: COLUMN_X.topic, y: 0 })
    expect(pos['topic:orders']).toEqual({ x: COLUMN_X.topic, y: ROW_GAP })
    expect(pos['table:general_orders']).toEqual({ x: COLUMN_X.table, y: ROW_GAP })
    expect(nodes.find(n => n.id === 'topic:orders')!.data.ratePerSec).toBe(12.5)
  })

  it('labels rate edges, dashes structural ones and activates them from the topic rate', () => {
    const { edges } = buildFlowElements(graph, true)
    const byId = Object.fromEntries(edges.map(e => [e.id, e.data]))
    expect(byId['instance:h:1->topic:orders']).toEqual({ active: true, rateLabel: '13/s', dashed: false })
    expect(byId['instance:h:1->topic:audit']).toMatchObject({ active: false })
    expect(byId['topic:orders->table:general_orders']).toEqual({ active: true, rateLabel: undefined, dashed: true })
  })

  it('spawns particles only in live mode', () => {
    expect(buildFlowElements(graph, true).particleRates).toEqual({
      'instance:h:1->topic:orders': 12.5,
      'topic:orders->table:entity_order': 12.5,
      'topic:orders->table:general_orders': 12.5,
    })
    expect(buildFlowElements(graph, false).particleRates).toEqual({})
  })

  it.each([[0.25, '0.3'], [12.5, '13'], [1500, '1.5k']])('formats %d as %s', (r, s) => expect(formatRate(r)).toBe(s))
})
```

`ui/src/hooks/useTelemetryFlow.test.tsx`:
```tsx
// @vitest-environment jsdom
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import { act, renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { telemetryApi, type FlowGraph } from '../api/telemetry'
import { useTelemetryFlow } from './useTelemetryFlow'
import { FakeEventSource } from '../test/fakeEventSource'

const GRAPH: FlowGraph = { from: 'a', to: 'b', nodes: [{ id: 'topic:orders', kind: 'topic', label: 'orders' }], edges: [] }

function wrapper() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>
}

beforeEach(() => { FakeEventSource.install() })
afterEach(() => { vi.restoreAllMocks(); vi.unstubAllGlobals() })

describe('useTelemetryFlow', () => {
  it('follows /flow/stream while live', () => {
    const spy = vi.spyOn(telemetryApi, 'flow')
    const { result } = renderHook(() => useTelemetryFlow({ live: true, from: 0, to: 60_000, spanMs: 60_000 }), { wrapper: wrapper() })
    const es = FakeEventSource.latest()
    expect(es.url).toMatch(/\/v1\/telemetry\/flow\/stream$/)

    act(() => { es.open(); es.emit('flow', GRAPH) })

    expect(result.current).toMatchObject({ graph: GRAPH, live: true, connected: true })
    expect(spy).not.toHaveBeenCalled()
  })

  it('aggregates a past window with GET /flow and opens no stream', async () => {
    const spy = vi.spyOn(telemetryApi, 'flow').mockResolvedValue(GRAPH)
    const { result } = renderHook(() => useTelemetryFlow({ live: false, from: 1000, to: 5000, spanMs: 4000 }), { wrapper: wrapper() })

    await waitFor(() => expect(result.current.graph).toEqual(GRAPH))
    expect(result.current.live).toBe(false)
    expect(spy).toHaveBeenCalledWith(1000, 5000)
    expect(FakeEventSource.instances).toHaveLength(0)
  })
})
```

- [ ] **Step 2: Run them and see them fail.**
Run: `cd ui && pnpm exec vitest run src/lib/flowLayout.test.ts src/hooks/useTelemetryFlow.test.tsx`
Expected: FAIL: unresolved imports `./flowLayout` and `./useTelemetryFlow`.

- [ ] **Step 3: Implement.**

`ui/src/lib/flowLayout.ts`:
```ts
import type { Edge, Node } from '@xyflow/react'
import type { FlowGraph, FlowNodeKind } from '../api/telemetry'
import type { ParticleEdgeData } from '../components/ClusterFlowMap'

export const COLUMN_X: Record<FlowNodeKind, number> = { instance: 0, topic: 320, table: 640 }
export const ROW_GAP = 90

export interface TelemetryNodeData extends Record<string, unknown> {
  kind: FlowNodeKind
  label: string
  ratePerSec: number | null
}

export interface FlowElements {
  nodes: Node<TelemetryNodeData>[]
  edges: Edge<ParticleEdgeData>[]
  /** edge id → records/s, for particles; empty unless live. */
  particleRates: Record<string, number>
}

export function formatRate(r: number): string {
  if (r >= 1000) return `${(r / 1000).toFixed(1)}k`
  if (r >= 10) return Math.round(r).toString()
  return r.toFixed(1)
}

/** Sum of instance→topic write rates per topic node id. */
function topicRates(graph: FlowGraph): Map<string, number> {
  const rates = new Map<string, number>()
  for (const e of graph.edges) {
    if (e.recordsPerSec !== null && e.target.startsWith('topic:')) {
      rates.set(e.target, (rates.get(e.target) ?? 0) + e.recordsPerSec)
    }
  }
  return rates
}

/** instance → topic → table columns; topic→table edges borrow their topic's rate. */
export function buildFlowElements(graph: FlowGraph, live: boolean): FlowElements {
  const rates = topicRates(graph)
  const row: Record<FlowNodeKind, number> = { instance: 0, topic: 0, table: 0 }
  const nodes = [...graph.nodes]
    .sort((a, b) => a.label.localeCompare(b.label))
    .map(n => ({
      id: n.id,
      type: 'telemetryNode',
      position: { x: COLUMN_X[n.kind], y: (row[n.kind]++) * ROW_GAP },
      data: { kind: n.kind, label: n.label, ratePerSec: n.kind === 'topic' ? rates.get(n.id) ?? null : null },
    }))
  const particleRates: Record<string, number> = {}
  const edges = graph.edges.map(e => {
    const rate = e.recordsPerSec ?? rates.get(e.source) ?? 0
    if (live && rate > 0) particleRates[e.id] = rate
    return {
      id: e.id,
      source: e.source,
      target: e.target,
      type: 'particleEdge',
      data: {
        active: rate > 0,
        rateLabel: e.recordsPerSec !== null && e.recordsPerSec > 0 ? `${formatRate(e.recordsPerSec)}/s` : undefined,
        dashed: e.recordsPerSec === null,
      },
    }
  })
  return { nodes, edges, particleRates }
}
```

`ui/src/hooks/useTelemetryFlow.ts`:
```ts
import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { telemetryApi, type FlowGraph } from '../api/telemetry'
import type { ResolvedWindow } from '../stores/timeWindow'
import { useTelemetryStream } from './useTelemetryStream'

export interface TelemetryFlow {
  graph: FlowGraph | null
  live: boolean
  connected: boolean
  error: Error | null
}

/** Live: the last minute from /flow/stream. Past window: aggregated rates from GET /flow. */
export function useTelemetryFlow(win: ResolvedWindow): TelemetryFlow {
  const [liveGraph, setLiveGraph] = useState<FlowGraph | null>(null)
  const stream = useTelemetryStream(win.live ? telemetryApi.flowStreamUrl() : null, {
    onEvent: (name, data) => {
      if (name === 'flow') setLiveGraph(JSON.parse(data) as FlowGraph)
    },
  })
  const past = useQuery({
    queryKey: ['telemetry', 'flow', win.live ? 'live' : win.from, win.live ? 'live' : win.to],
    queryFn: () => telemetryApi.flow(win.from, win.to),
    enabled: !win.live,
    staleTime: Infinity,
    retry: false,
  })
  return win.live
    ? { graph: liveGraph, live: true, connected: stream.connected, error: null }
    : { graph: past.data ?? null, live: false, connected: false, error: (past.error as Error | null) ?? null }
}
```

`ui/src/components/telemetry/TelemetryFlowMap.tsx`:
```tsx
import '@xyflow/react/dist/style.css'
import {
  ReactFlow, ReactFlowProvider, Background, BackgroundVariant, Handle, Position,
  useNodesState, useEdgesState, useReactFlow, type Edge, type Node, type NodeProps,
} from '@xyflow/react'
import { useEffect, useRef } from 'react'
import {
  ParticleContext, ParticleEdge, makeParticleStore, useAnimationLoop, type ParticleStore,
  nodeBase, nodeHeader, nodeTitle, jobTypeLabel, handleStyle,
} from '../ClusterFlowMap'
import { buildFlowElements, formatRate, type TelemetryNodeData } from '../../lib/flowLayout'
import { useTelemetryFlow } from '../../hooks/useTelemetryFlow'
import { goLive, useTimeWindow } from '../../stores/timeWindow'
import { TelemetryUnavailableError } from '../../api/telemetry'
import { ErrorMessage } from '../ErrorMessage'

const KIND_LABEL = { instance: 'NODE', topic: 'TOPIC', table: 'TABLE' } as const
const PARTICLE_COLOR = '#3E6A44'
const MAX_PARTICLES_PER_SECOND = 8

function TelemetryNode({ data }: NodeProps<Node<TelemetryNodeData>>) {
  return (
    <div style={{ ...nodeBase, minWidth: 180 }}>
      {data.kind !== 'instance' && <Handle type="target" position={Position.Left} style={handleStyle} />}
      <div style={nodeHeader}>
        <span style={jobTypeLabel}>{KIND_LABEL[data.kind]}</span>
        <span style={nodeTitle}>{data.label}</span>
      </div>
      {data.ratePerSec !== null && (
        <div style={{ fontSize: '0.6875rem', color: 'var(--ink-secondary)', fontFamily: 'var(--font-mono)' }}>
          {formatRate(data.ratePerSec)}/s written
        </div>
      )}
      {data.kind !== 'table' && <Handle type="source" position={Position.Right} style={handleStyle} />}
    </div>
  )
}

const nodeTypes = { telemetryNode: TelemetryNode }
const edgeTypes = { particleEdge: ParticleEdge }

const fmt = (ms: number) =>
  new Date(ms).toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' })

function Inner({ store }: { store: ParticleStore }) {
  const win = useTimeWindow()
  const { graph, live, connected, error } = useTelemetryFlow(win)
  const [nodes, setNodes, onNodesChange] = useNodesState<Node>([])
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([])
  const { fitView } = useReactFlow()
  const rates = useRef<Record<string, number>>({})
  const fitted = useRef(false)
  useAnimationLoop(store)

  useEffect(() => {
    if (!graph) {
      setNodes([])
      setEdges([])
      rates.current = {}
      return
    }
    const el = buildFlowElements(graph, live)
    // keep dragged positions: replace only data on existing nodes
    setNodes(prev => {
      const byId = new Map(prev.map(n => [n.id, n]))
      return el.nodes.map(n => {
        const existing = byId.get(n.id)
        return existing ? { ...existing, data: n.data } : n
      })
    })
    setEdges(el.edges)
    rates.current = el.particleRates
    if (!live) el.edges.forEach(e => store.clear(e.id))
    if (!fitted.current && el.nodes.length > 0) {
      fitted.current = true
      setTimeout(() => { void fitView({ padding: 0.2, duration: 300 }) }, 50)
    }
  }, [graph, live, setNodes, setEdges, store, fitView])

  // Live particles: about one per record per second, capped per edge.
  useEffect(() => {
    if (!live) return
    const id = window.setInterval(() => {
      for (const [edgeId, rate] of Object.entries(rates.current)) {
        store.spawn(edgeId, Math.min(MAX_PARTICLES_PER_SECOND, Math.max(1, Math.round(rate))), PARTICLE_COLOR)
      }
    }, 1000)
    return () => window.clearInterval(id)
  }, [live, store])

  return (
    <div style={{ position: 'relative', width: '100%', height: 560, background: 'var(--surface-raised)', borderRadius: 'var(--radius-md)', border: '1px solid var(--rule)', overflow: 'hidden' }}>
      <div style={{ position: 'absolute', top: 12, left: 16, right: 16, display: 'flex', alignItems: 'center', gap: 10, zIndex: 10 }}>
        <span style={{ fontSize: 'var(--type-micro-size)', letterSpacing: 'var(--type-micro-tracking)', textTransform: 'uppercase', fontWeight: 600, color: 'var(--ink-tertiary)' }}>
          Telemetry Flow
        </span>
        {live ? (
          <span style={{ fontSize: 'var(--type-caption-size)', color: connected ? 'var(--signal-live)' : 'var(--signal-error)' }}>
            {connected ? '● LIVE · last minute' : 'CONNECTING…'}
          </span>
        ) : (
          <span role="status" data-testid="flow-past-banner" style={{ fontSize: 'var(--type-caption-size)', color: 'var(--ink-secondary)' }}>
            Showing {fmt(win.from)}–{fmt(win.to)} ·{' '}
            <button type="button" onClick={() => goLive()} style={{ background: 'none', border: 'none', color: 'var(--accent)', cursor: 'pointer', padding: 0 }}>
              back to live
            </button>
          </span>
        )}
      </div>
      {error && !(error instanceof TelemetryUnavailableError) && (
        <div style={{ position: 'absolute', top: 44, left: 16, right: 16, zIndex: 10 }}><ErrorMessage message={error.message} /></div>
      )}
      {graph && graph.nodes.length === 0 && (
        <div style={{ position: 'absolute', inset: 0, display: 'flex', alignItems: 'center', justifyContent: 'center', color: 'var(--ink-tertiary)' }}>
          No recording activity in this window.
        </div>
      )}
      <ReactFlow
        nodes={nodes} edges={edges}
        onNodesChange={onNodesChange} onEdgesChange={onEdgesChange}
        nodeTypes={nodeTypes} edgeTypes={edgeTypes}
        defaultEdgeOptions={{ zIndex: 1000 }}
        proOptions={{ hideAttribution: true }}
        colorMode="light"
        style={{ background: 'transparent' }}
        nodesDraggable nodesConnectable={false} elementsSelectable={false}
      >
        <Background variant={BackgroundVariant.Dots} gap={20} size={1} color="var(--rule)" />
      </ReactFlow>
    </div>
  )
}

/** Flow map from telemetry: live (particles) or aggregated for a past window (no particles). */
export function TelemetryFlowMap() {
  const storeRef = useRef<ParticleStore | null>(null)
  if (!storeRef.current) storeRef.current = makeParticleStore()
  return (
    <ParticleContext.Provider value={storeRef.current}>
      <ReactFlowProvider>
        <Inner store={storeRef.current} />
      </ReactFlowProvider>
    </ParticleContext.Provider>
  )
}
```

In `ui/src/routes/cluster/index.tsx`:
- after `import { ClusterFlowMapObjects } from '../../components/ClusterFlowMapObjects'`, add:
```ts
import { TelemetryFlowMap } from '../../components/telemetry/TelemetryFlowMap'
import { TimeWindowBar } from '../../components/TimeWindowBar'
import { TelemetryUnavailableBanner } from '../../components/TelemetryUnavailableBanner'
```
- replace `type Tab = 'map' | 'detail'` with `type Tab = 'map' | 'telemetry' | 'detail'`;
- replace `{(['map', 'detail'] as Tab[]).map(t => (` with `{(['map', 'telemetry', 'detail'] as Tab[]).map(t => (`;
- replace `{t === 'map' ? 'Flow Map' : 'Detail'}` with `{t === 'map' ? 'Flow Map' : t === 'telemetry' ? 'Telemetry Flow' : 'Detail'}`;
- replace `      {tab === 'map' && <ClusterFlowMapObjects />}` with:
```tsx
      {tab === 'map' && <ClusterFlowMapObjects />}

      {tab === 'telemetry' && (
        <>
          <TimeWindowBar />
          <TelemetryUnavailableBanner />
          <TelemetryFlowMap />
        </>
      )}
```

- [ ] **Step 4: Run the tests and build.**
Run: `cd ui && pnpm exec vitest run src/lib/flowLayout.test.ts src/hooks/useTelemetryFlow.test.tsx && pnpm build`
Expected: the tests PASS, and the build succeeds.

- [ ] **Step 5: Commit.**
```bash
git add ui/src/lib/flowLayout.ts ui/src/lib/flowLayout.test.ts ui/src/hooks/useTelemetryFlow.ts ui/src/hooks/useTelemetryFlow.test.tsx \
  ui/src/components/telemetry/TelemetryFlowMap.tsx ui/src/routes/cluster/index.tsx
git commit -m "UI: telemetry flow map, live from /flow/stream or aggregated for a past window

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 8: Playwright smoke test and final verification

**Files:**
- Modify: `ui/package.json`, `ui/pnpm-lock.yaml` (`@playwright/test`, `"e2e"` script), `ui/.gitignore`
- Create: `ui/playwright.config.ts`, `ui/e2e/telemetry-metrics.e2e.ts`

**Interfaces:**
- Consumes: the `/metrics` page and its test ids: `metric-chart-written`, `metrics-step`, `time-window-live`, `time-window-bar` and `telemetry-unavailable`.
- Produces: `pnpm e2e`, a smoke test with the backend mocked through `page.route`. No Joxette instance is needed.

- [ ] **Step 1: Install Playwright.**
Run: `cd ui && pnpm add -D @playwright/test@^1.65.2 && pnpm exec playwright install chromium`
Then add `"e2e": "playwright test"` to `scripts` in `ui/package.json`, after `"test"`, and append to `ui/.gitignore`:
```
test-results
playwright-report
```

- [ ] **Step 2: Write the config and the smoke test.**

`ui/playwright.config.ts`:
```ts
import { defineConfig, devices } from '@playwright/test'

// Smoke tests for the telemetry UI. The backend is mocked per test with page.route,
// so only the Vite dev server runs. Files are *.e2e.ts, which Vitest does not collect.
export default defineConfig({
  testDir: './e2e',
  testMatch: /.*\.e2e\.ts$/,
  timeout: 60_000,
  retries: 0,
  use: { baseURL: 'http://localhost:5179', viewport: { width: 1280, height: 900 } },
  projects: [{ name: 'chromium', use: { ...devices['Desktop Chrome'], viewport: { width: 1280, height: 900 } } }],
  webServer: {
    command: 'pnpm exec vite --port 5179 --strictPort',
    url: 'http://localhost:5179',
    reuseExistingServer: !process.env.CI,
    timeout: 120_000,
  },
})
```

`ui/e2e/telemetry-metrics.e2e.ts`:
```ts
import { expect, test, type Page } from '@playwright/test'

const API = 'http://localhost:8080'

/** Mocks the Joxette API. Series data is a sine wave on the requested grid. */
async function mockTelemetry(page: Page, opts: { unavailable?: boolean } = {}): Promise<URL[]> {
  const seriesRequests: URL[] = []
  // registered first, so it matches last
  await page.route(`${API}/**`, route => route.fulfill({ json: [] }))
  await page.route(`${API}/v1/telemetry/metrics/stream**`, route =>
    route.fulfill({ status: 200, headers: { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' }, body: ': ok\n\n' }))
  await page.route(`${API}/v1/telemetry/metrics/series**`, route => {
    const u = new URL(route.request().url())
    seriesRequests.push(u)
    if (opts.unavailable) {
      return route.fulfill({
        status: 503,
        contentType: 'application/problem+json',
        body: JSON.stringify({
          type: 'https://joxette.dev/problems/upstream-unavailable', title: 'Upstream Unavailable', status: 503,
          detail: 'Telemetry unavailable: connection refused', errorCode: 'ERR_UPSTREAM_UNAVAILABLE',
        }),
      })
    }
    const step = Number(u.searchParams.get('step'))
    const from = Math.floor(Date.parse(u.searchParams.get('from')!) / 1000 / step) * step
    const to = Date.parse(u.searchParams.get('to')!) / 1000
    const buckets = []
    for (let t = from; t < to; t += step) {
      buckets.push({ t: new Date(t * 1000).toISOString(), value: 50 + 40 * Math.sin(t / 600), min: null, max: null })
    }
    return route.fulfill({
      json: {
        name: u.searchParams.get('name'), tags: {}, kind: 'COUNTER', unit: null, stepSeconds: step,
        from: new Date(from * 1000).toISOString(), to: new Date(to * 1000).toISOString(), buckets,
      },
    })
  })
  return seriesRequests
}

async function chartBox(page: Page) {
  const box = await page.getByTestId('metric-chart-written').locator('canvas').first().boundingBox()
  if (!box) throw new Error('chart not rendered')
  return box
}

async function dragRight(page: Page, times: number) {
  const box = await chartBox(page)
  const y = box.y + box.height / 2
  for (let i = 0; i < times; i++) {
    await page.mouse.move(box.x + box.width * 0.15, y)
    await page.mouse.down()
    await page.mouse.move(box.x + box.width * 0.85, y, { steps: 12 })
    await page.mouse.up()
  }
}

test('wheel zoom changes the step', async ({ page }) => {
  const requests = await mockTelemetry(page)
  await page.goto('/metrics')
  await expect.poll(() => requests.length).toBeGreaterThan(0)
  expect(requests.every(u => u.searchParams.get('step') === '10')).toBe(true)
  await expect(page.getByTestId('metrics-step')).toHaveText('step 10s')

  const box = await chartBox(page)
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
  for (let i = 0; i < 12; i++) await page.mouse.wheel(0, 400)   // wheel down zooms out

  await expect.poll(() => requests.some(u => Number(u.searchParams.get('step')) > 10), { timeout: 15_000 }).toBe(true)
  await expect(page.getByTestId('metrics-step')).not.toHaveText('step 10s')
})

test('panning loads the adjacent chunk', async ({ page }) => {
  const requests = await mockTelemetry(page)
  await page.goto('/metrics')
  await expect.poll(() => requests.length).toBeGreaterThan(0)
  const earliest = () => Math.min(...requests.map(u => Date.parse(u.searchParams.get('from')!)))
  const before = earliest()

  await dragRight(page, 4)   // drag right = back in time

  await expect.poll(earliest, { timeout: 15_000 }).toBeLessThan(before)
  await expect(page).toHaveURL(/from=/)
})

test('Live re-pins the window', async ({ page }) => {
  await mockTelemetry(page)
  await page.goto('/metrics')
  await expect(page.getByTestId('metric-chart-written').locator('canvas').first()).toBeVisible()

  await dragRight(page, 2)
  await expect(page).toHaveURL(/from=/)

  await page.getByTestId('time-window-live').click()
  await expect(page).not.toHaveURL(/from=/)
  await expect(page.getByTestId('time-window-bar')).toContainText('Live')
})

test('shows the telemetry-unavailable banner', async ({ page }) => {
  await mockTelemetry(page, { unavailable: true })
  await page.goto('/metrics')

  await expect(page.getByTestId('telemetry-unavailable')).toContainText('Telemetry unavailable')
})
```

- [ ] **Step 3: Run the smoke test.**
Run: `cd ui && pnpm e2e`
Expected: 4 passed.

If `wheel zoom changes the step` fails, run it once with `deltaY = -400`, to check whether this build zooms in on a positive delta. If the step then changes, swap the sign in the test and note that in the commit message. Do not loosen the assertion.

- [ ] **Step 4: Run the full UI verification.**
Run:
```bash
cd ui && pnpm test && pnpm build && \
pnpm exec tsc --noEmit 2>&1 | grep -E "src/(api/telemetry|stores/(timeWindow|telemetryStatus)|lib/(telemetryStep|seriesStream|chartSync|traceLayout|flowLayout)|hooks/(useTelemetryStream|useMetricsStream|useSeriesChunks|useLiveSeries|useTelemetryFlow|useTraces|useWindowedHistory|useElementWidth)|components/(TimeWindow|TelemetryUnavailable|telemetry/)|routes/(metrics|traces|cluster|compaction|retention|reconciliation)|e2e/)"; test $? -eq 1
```
Expected:
- all Vitest suites pass;
- the build succeeds;
- the `tsc` filter prints nothing, so the final `test` exits 0. Type errors in files this plan did not touch are out of scope.

- [ ] **Step 5: Do a manual check against the real stack (no commit).** With 3a merged, run:
```bash
JOXETTE_TELEMETRY_OTLP_ENABLED=true JOXETTE_TELEMETRY_QUERY_ENABLED=true docker compose -f docker-compose.app.yml --profile telemetry up -d
cd ui && pnpm dev
```
Then check `/metrics`, `/traces`, Cluster → Telemetry Flow, and `/compaction` after `curl -s -X POST localhost:8080/v1/compaction/trigger -H 'Content-Type: application/json' -d '{}'`:
- charts fill and move live;
- wheel and drag stay linked across the charts;
- the compaction trace opens in the waterfall;
- the history row links to it;
- `docker stop joxette-telemetry` shows the banner within about 5 s, and `docker start joxette-telemetry` clears it.

If any metric name differs from the chart definitions, list the real names with the `duckdb -f` query in `docs/telemetry.md` and fix them in the `CHARTS` list in `routes/metrics/index.tsx`.

- [ ] **Step 6: Commit.**
```bash
git add ui/package.json ui/pnpm-lock.yaml ui/.gitignore ui/playwright.config.ts ui/e2e/telemetry-metrics.e2e.ts
git commit -m "UI: Playwright smoke test for telemetry charts (zoom step, chunk load, Live, unavailable)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

## Spec coverage

| Spec bullet | Task |
|---|---|
| `useTimeWindow()` TanStack Store `{from, to, live}`, synced to `?from=…&to=…`; no params = live | 2 |
| Flow map, `/metrics` charts, trace and history lists all read the shared window | 4, 5, 6, 7 |
| `/metrics` charts on `lightweight-charts` 5.x with the attribution logo on; Recharts kept elsewhere | 4 (and the move of the old page) |
| Wheel zooms around the cursor, drag pans, pinch zooms; time axis relabels | 4 (`handleScale`/`handleScroll`, `timeVisible`) |
| Shared visible range and crosshair across `/metrics` charts | 4 (`ChartSyncGroup`; the logical-range variant of `subscribeVisibleTimeRangeChange`, see decisions) |
| Live mode: right edge pinned, pushed buckets via `series.update()` without changing zoom | 3 (`useLiveSeries` on `MetricsStreamProvider`), 4 (`MetricChart`) |
| Scrolling back unpins; Live button (`scrollToRealTime`) pins again | 2 (`TimeWindowBar`), 4 |
| Step ≈ 1 point per 2 px, rounded up to 10s…1d | 3 (`chooseStep`) |
| Server min 10 s / max 2000 points respected; zoom-out limited to 90 days | 3 (500-point chunks, retention clip), 2 (span clamp), 4 (range clamp) |
| Gaps drawn as gaps, never zero | 4 (whitespace points) |
| Lazy chunk loading, one chunk per viewport at the same step; cache `(series, step, chunkStart)` where the series id includes `agg`; new keys on step change | 3 |
| Per-metric `agg` (sum for lag and depth, avg for latencies, none for counters) on the series GET and the stream key | 1 (`SeriesSpec.agg`, `encodeSeriesKey`, `seriesId`, `telemetryApi.series`), 3 (cache keys, `useLiveSeries`), 4 (`CHARTS`) |
| SSE hook with gap refetch on reconnect, no `Last-Event-ID`; one multiplexed connection per page, reconnecting (debounced, with gap refetch) when the key set changes | 3 (`useTelemetryStream`, `SeriesStreamRegistry`, `MetricsStreamProvider`, `useLiveSeries`) |
| `event: unavailable` → banner, resume when back | 1, 3 |
| Trace waterfall view | 5 |
| Traces and history filter to the visible window; an entry opens the waterfall | 5, 6 |
| Flow map live from `/flow/stream` (last minute) | 7 |
| Past window: aggregated rates, no particles, banner "Showing <from>–<to> · back to live" | 7 |
| Telemetry-unavailable banner | 1 (used in 4, 5, 7) |
| Testing "UI" (Vitest): `useTimeWindow` URL sync, live pin and unpin, step selection, chunk cache keys, series, flow and trace hooks with mocked API and SSE | 2, 3, 5, 7 (+ 4 chart sync, 6 history) |
| Testing "UI" (Playwright): wheel zoom changes step, panning loads adjacent chunk, Live re-pins, unavailable banner | 8 |
| Rollout 3: old paths remain alongside | Global Constraints, 4 (`/metrics/prometheus`), 7 (old map stays default) |
