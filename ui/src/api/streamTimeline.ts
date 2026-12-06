import { API_V1_BASE, cassettesApi, type Header } from './client'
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

// ---- DTOs (docs/openapi.json, /v1/timeline/*) ------------------------------------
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
/** The parts of a record the side panel shows beyond the event itself. */
export interface StreamRecord { value: string | null; headers: Header[] }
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

/**
 * Stable identity of what the server is asked, independent of the order of topics, pinned
 * values and hide chips. Dim chips are not part of it. `pinned` is read only by /density,
 * so it is included only on request (`withPinned`): pinning a lane must not invalidate
 * the events or follow caches.
 */
export function streamQueryId(q: StreamQueryParams, withPinned = false): string {
  const source = q.source.kind === 'topics'
    ? { kind: 'topics', topics: [...q.source.topics].sort() }
    : q.source
  const hide = q.hide.filter(c => c.mode === 'hide').map(encodeFilter).sort()
  return JSON.stringify({
    source, lanesBy: q.lanesBy, colourBy: q.colourBy, hide,
    ...(withPinned ? { pinned: [...q.pinned].sort() } : {}),
  })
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

/** Margin around a topic record's Kafka timestamp for its lookup (P1); generous, the window only has to prune files. */
export const RECORD_LOOKUP_MARGIN_MS = 1000

/** Pages followed while looking for one entity record within its millisecond. */
const MAX_VALUE_PAGES = 10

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

  /** The full record (value as base64url or text, and headers) through the existing cassette replay endpoints. */
  async eventRecord(ev: StreamEvent, source: StreamSource, signal?: AbortSignal): Promise<StreamRecord | null> {
    const of = (r: { value: string | null; headers?: Header[] | null }): StreamRecord => ({ value: r.value ?? null, headers: r.headers ?? [] })
    if (source.kind === 'entity') {
      const t = Date.parse(ev.timestamp)
      let cursor: string | undefined
      for (let i = 0; i < MAX_VALUE_PAGES; i++) {
        const page = await cassettesApi.getEntityRecords(source.type, source.id, { from: iso(t), to: iso(t + 1), limit: 50, order: 'asc', cursor }, signal)
        const hit = page.data.find(r => r.topic === ev.topic && r.partition === ev.partition && r.offset === ev.offset)
        if (hit) return of(hit)
        if (!page.hasMore || !page.nextCursor) return null
        cursor = page.nextCursor
      }
      return null
    }
    // P1: the replay query filters `from`/`to` on kafka_timestamp (inclusive), whose per-file min/max stats let
    // DuckLake skip files; without a bound, an offset lookup may open every file whose offset range overlaps.
    // The window is whole milliseconds around the event's (possibly microsecond) timestamp, so it always holds it.
    const t = Date.parse(ev.timestamp)
    const bounds = Number.isFinite(t) ? { from: iso(t - RECORD_LOOKUP_MARGIN_MS), to: iso(t + RECORD_LOOKUP_MARGIN_MS) } : {}
    const page = await cassettesApi.getTopicRecords(ev.topic,
      { partition: ev.partition, offset_from: ev.offset, offset_to: ev.offset, limit: 1, ...bounds }, signal)
    return page.data[0] ? of(page.data[0]) : null
  },

  /** The full value only (see eventRecord). */
  async eventValue(ev: StreamEvent, source: StreamSource): Promise<string | null> {
    return (await streamTimelineApi.eventRecord(ev, source))?.value ?? null
  },
}
