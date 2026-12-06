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
