import { API_V1_BASE, type Header } from './client'
import { markStreamAvailable, markStreamUnavailable } from '../stores/streamStatus'

/** The lane of a NULL dimension value; the backend uses the same literal. */
export const NONE_LANE = '(none)'

export type LaneDimension = 'topic' | 'partition' | 'messageType' | `header:${string}` | `json:${string}` | `entity:${string}` | `matcher:${string}`

/** `entity:<type>` → `<type>`, else null. */
export const entityTypeOf = (d: string): string | null => (d.startsWith('entity:') ? d.slice(7) : null)

/** `matcher:<type>` → `<type>`, else null. */
export const matcherTypeOf = (d: string): string | null => (d.startsWith('matcher:') ? d.slice(8) : null)

/** A path with at most this many distinct values in the sample makes a good lane. */
export const LOW_CARDINALITY = 50
export type FilterKey = LaneDimension | 'key'
export type FilterMode = 'dim' | 'hide' | 'only'
export interface FilterChip { mode: FilterMode; key: FilterKey; value: string }

/** Hide and only chips select events on the server; dim chips select nothing (the server only judges them, see `dimmed`). */
export const isServerFilter = (c: FilterChip): boolean => c.mode !== 'dim'

export type StreamSource =
  | { kind: 'topics'; topics: string[] }
  | { kind: 'entity'; type: string; id: string }
  /** Every entity of one type. */
  | { kind: 'entityType'; type: string }

export interface StreamQueryParams {
  source: StreamSource
  lanesBy: LaneDimension
  colourBy: LaneDimension | null
  /** Chips: 'hide' and 'only' go to every endpoint as `filter`; 'dim' only to events and follow, as `dim`. */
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
  /** With an entity dimension: source-topic events with no row for that type; else null. */
  unattributed?: number | null
}
export interface FieldPath { path: string; present: number; distinct: number; sampleValues: string[] }
export interface FieldsResponse { paths: FieldPath[]; entityTypes: string[]; messageTypes: boolean; sampled: number }
/** One value of a `matcher:<type>` dimension: the matcher's id, and `label` to show (its name, or `#<ordinal + 1>`). */
export interface MatcherLabel { id: number; name: string | null; ordinal: number; label: string }
export interface MatchersResponse { type: string; matchers: MatcherLabel[] }
export interface ValueCount { value: string; count: number }
export interface HeaderKey { key: string; present: number; distinct: number; sampleValues: string[] }
export interface HeaderKeysResponse { keys: HeaderKey[]; sampled: number }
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
  /**
   * Only when the request carried dim chips: true when the full record misses any of them (judged by the server; a JSON
   * chip on a value that is not JSON counts as a match). Which chips judged it: `serverDimmed`.
   */
  dimmed?: boolean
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

export function sourceParams(source: StreamSource): [string, string][] {
  if (source.kind === 'entityType') return [['entityType', source.type]]
  return source.kind === 'topics' ? [['topics', source.topics.join(',')]] : [['entity', `${source.type}:${source.id}`]]
}

/** A dim chip as the `dim` param: `<key>:<value>`. */
export const encodeDim = (c: FilterChip): string => `${c.key}:${c.value}`

/** Query parameters common to the three endpoints; `pinned` only for density, `dim` only for events and follow. */
export function queryParams(q: StreamQueryParams, withPinned: boolean, withDims = false): [string, string][] {
  const out: [string, string][] = sourceParams(q.source)
  out.push(['lanesBy', q.lanesBy])
  if (q.colourBy) out.push(['colourBy', q.colourBy])
  for (const c of q.hide) if (isServerFilter(c)) out.push(['filter', encodeFilter(c)])
  if (withPinned) for (const p of q.pinned) out.push(['pinned', p])
  if (withDims) for (const c of q.hide) if (c.mode === 'dim') out.push(['dim', encodeDim(c)])
  return out
}

/** The identity of a set of dim chips (as `dim` params), independent of their order. */
export const dimKeyFromParams = (dims: string[]): string => JSON.stringify([...dims].sort())
export const dimKeyOf = (chips: FilterChip[]): string => dimKeyFromParams(chips.filter(c => c.mode === 'dim').map(encodeDim))

/**
 * The dim chips each received event was judged by (events are immutable, so a WeakMap). An event carries `dimmed` for
 * the chips of its request only: after a dim change it must not be trusted until it is fetched again.
 */
const judgedBy = new WeakMap<StreamEvent, string>()

/** Records that `events` were judged by the dim chips `dimKey` (see `dimKeyOf`). */
export function markJudged(events: StreamEvent[], dimKey: string): void {
  for (const e of events) if (typeof e.dimmed === 'boolean') judgedBy.set(e, dimKey)
}

/**
 * The server's verdict for an event under the dim chips `dimKey`: its `dimmed`, unless it was judged by other chips
 * (then undefined: the browser judges it). An event with `dimmed` but no record of its chips is taken as is.
 */
export function serverDimmed(e: StreamEvent, dimKey: string): boolean | undefined {
  if (typeof e.dimmed !== 'boolean') return undefined
  const by = judgedBy.get(e)
  return by === undefined || by === dimKey ? e.dimmed : undefined
}

/**
 * Stable identity of what the server is asked, independent of the order of topics, pinned
 * values and hide chips. Dim chips are not part of it (see `streamEventsQueryId`). `pinned` is read only by /density,
 * so it is included only on request (`withPinned`): pinning a lane must not invalidate
 * the events or follow caches. `keep` (density's kept lanes, see `useStreamData`) joins the density id, sorted, only
 * when non-empty, so a view that never folds a lane keeps today's key.
 */
export function streamQueryId(q: StreamQueryParams, withPinned = false, keep: readonly string[] = []): string {
  const source = q.source.kind === 'topics'
    ? { kind: 'topics', topics: [...q.source.topics].sort() }
    : q.source
  const hide = q.hide.filter(isServerFilter).map(encodeFilter).sort()
  return JSON.stringify({
    source, lanesBy: q.lanesBy, colourBy: q.colourBy, hide,
    ...(withPinned ? { pinned: [...q.pinned].sort() } : {}),
    ...(withPinned && keep.length > 0 ? { keep: [...keep].sort() } : {}),
  })
}

/**
 * The key of the events and follow requests: `streamQueryId` plus the sorted dim chips, which they send (the server
 * judges each event's `dimmed`). A dim change refetches the events in view, never density.
 */
export function streamEventsQueryId(q: StreamQueryParams): string {
  return JSON.stringify([streamQueryId(q), dimKeyOf(q.hide)])
}

interface Problem { detail?: string; errorCode?: string }

function url(path: string, params: [string, string][]): string {
  const u = new URL(`${API_V1_BASE}${path}`)
  for (const [k, v] of params) u.searchParams.append(k, v)
  return u.toString()
}

/**
 * Names a timeline read so the server can stop it when the browser abandons it (`POST /timeline/requests/{id}/cancel`).
 * A query parameter, not a header: a custom header would make every cross-origin GET preflighted. Added to the URL here,
 * after any cache key was derived, so it never reaches query keys.
 */
export const REQUEST_ID_PARAM = 'requestId'

/**
 * Tells the server to stop request `id`; best effort. A CORS-simple POST (no body, no headers, so no preflight and no
 * API key needed), `keepalive` so it outlives a page being left.
 */
function cancelOnServer(id: string): void {
  try {
    fetch(`${API_V1_BASE}/timeline/requests/${id}/cancel`, { method: 'POST', keepalive: true }).catch(() => {})
  } catch {
    // never let a cancel fail the caller
  }
}

/**
 * `quiet`: a suggestion read, whose success or failure says nothing about the stream's availability. `cancellable`:
 * one of the six reads the server can cancel (density, events, values, range, fields, header-keys); with a `signal` the
 * request then carries an id, and aborting it before the response arrives cancels the query on the server too. Other
 * reads (/matchers, /record) never send an id or a cancel.
 */
async function getJson<T>(href: string, signal?: AbortSignal, opts: { quiet?: boolean; cancellable?: boolean } = {}): Promise<T> {
  let onAbort: (() => void) | null = null
  if (signal && opts.cancellable) {
    const id = crypto.randomUUID()
    const u = new URL(href)
    u.searchParams.set(REQUEST_ID_PARAM, id)
    href = u.toString()
    onAbort = () => cancelOnServer(id)
    signal.addEventListener('abort', onAbort, { once: true })
  }
  let res: Response
  try {
    res = await fetch(href, { headers: { Accept: 'application/json' }, signal })
  } finally {
    // the response (or a failure) has arrived: the server is done with the query, nothing left to cancel
    if (signal && onAbort) signal.removeEventListener('abort', onAbort)
  }
  if (res.ok) {
    if (!opts.quiet) markStreamAvailable()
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
    if (!opts.quiet) markStreamUnavailable(detail)
    throw new StreamUnavailableError(detail)
  }
  if (res.status === 404) throw new NotFoundError(`HTTP 404: ${problem.detail ?? res.statusText}`)
  throw new Error(`HTTP ${res.status}: ${problem.detail ?? res.statusText}`)
}

/** `GET /timeline/range`: ISO instants, null/null when the source has no rows. */
export interface StreamRange { from: string | null; to: string | null }

/** A 404 from a timeline endpoint. */
export class NotFoundError extends Error {}

const iso = (ms: number) => new Date(ms).toISOString()

export const streamTimelineApi = {
  /** `keep`: lanes ranked ahead of the other unpinned ones when they have events, sent sorted (see `useStreamData`). */
  density(q: StreamQueryParams, fromMs: number, toMs: number, stepSeconds: number, signal?: AbortSignal,
    keep: readonly string[] = []): Promise<DensityResponse> {
    const p: [string, string][] = [...queryParams(q, true), ...[...keep].sort().map(k => ['keep', k] as [string, string]),
      ['from', iso(fromMs)], ['to', iso(toMs)], ['step', String(stepSeconds)]]
    return getJson(url('/timeline/density', p), signal, { cancellable: true })
  },

  async events(q: StreamQueryParams, fromMs: number, toMs: number,
    opts: { limit?: number; cursor?: string | null; find?: string | null }, signal?: AbortSignal): Promise<StreamEventPage> {
    const p: [string, string][] = [...queryParams(q, false, true), ['from', iso(fromMs)], ['to', iso(toMs)]]
    if (opts.limit !== undefined) p.push(['limit', String(opts.limit)])
    if (opts.cursor) p.push(['cursor', opts.cursor])
    if (opts.find) p.push(['find', opts.find])
    const page = await getJson<StreamEventPage>(url('/timeline/events', p), signal, { cancellable: true })
    markJudged(page.events, dimKeyOf(q.hide))
    return page
  },

  fields(source: StreamSource, fromMs: number, toMs: number, sample: number, signal?: AbortSignal): Promise<FieldsResponse> {
    return getJson(url('/timeline/fields', [...sourceParams(source), ['from', iso(fromMs)], ['to', iso(toMs)], ['sample', String(sample)]]),
      signal, { quiet: true, cancellable: true })
  },

  /** `GET /timeline/matchers`: names for a `matcher:<type>` dimension's ids (empty unless index reads are on). Quiet: a label read. */
  matchers(topics: string[], type: string, signal?: AbortSignal): Promise<MatchersResponse> {
    return getJson(url('/timeline/matchers', [['topics', topics.join(',')], ['type', type]]), signal, { quiet: true })
  },

  async values(source: StreamSource, hide: FilterChip[], dim: FilterKey, fromMs: number, toMs: number,
    opts: { prefix?: string; limit?: number }, signal?: AbortSignal): Promise<ValueCount[]> {
    const p: [string, string][] = [...sourceParams(source), ['dim', dim], ['from', iso(fromMs)], ['to', iso(toMs)]]
    if (opts.prefix) p.push(['prefix', opts.prefix])
    if (opts.limit !== undefined) p.push(['limit', String(opts.limit)])
    for (const c of hide) if (isServerFilter(c)) p.push(['filter', encodeFilter(c)])
    return (await getJson<{ values: ValueCount[] }>(url('/timeline/values', p), signal, { quiet: true, cancellable: true })).values
  },
  /**
   * `GET /timeline/header-keys`: the source's header keys in the window, the most common first. Without `q` the server
   * reads its newest 2000 rows; with it every row, keys containing `q` (case-insensitive, literal). Quiet: a suggestion read.
   */
  headerKeys(source: StreamSource, fromMs: number, toMs: number, opts: { q?: string; limit?: number },
    signal?: AbortSignal): Promise<HeaderKeysResponse> {
    const p: [string, string][] = [...sourceParams(source), ['from', iso(fromMs)], ['to', iso(toMs)]]
    if (opts.q) p.push(['q', opts.q])
    if (opts.limit !== undefined) p.push(['limit', String(opts.limit)])
    return getJson(url('/timeline/header-keys', p), signal, { quiet: true, cancellable: true })
  },

  /**
   * The source's recorded span from `/timeline/range`: its first and last Kafka timestamps, both null when it has no
   * rows. Not quiet: Fit reports a 503 as recordings being unavailable.
   */
  range(source: StreamSource, signal?: AbortSignal): Promise<StreamRange> {
    return getJson(url('/timeline/range', sourceParams(source)), signal, { cancellable: true })
  },

  followUrl(q: StreamQueryParams): string {
    return url('/timeline/follow', queryParams(q, false, true))
  },

  /**
   * One event's full value and headers from `/timeline/record`: by position, within a second of its Kafka timestamp
   * (so DuckLake prunes files), on the timeline's own connections so it never waits behind the recorder. Null when
   * the record is not there (404).
   */
  async eventRecord(ev: StreamEvent, source: StreamSource, signal?: AbortSignal): Promise<StreamRecord | null> {
    const href = url('/timeline/record', [...sourceParams(source), ['topic', ev.topic], ['partition', String(ev.partition)],
      ['offset', String(ev.offset)], ['at', ev.timestamp]])
    try {
      const r = await getJson<{ value: string | null; headers?: Header[] | null }>(href, signal)
      return { value: r.value ?? null, headers: r.headers ?? [] }
    } catch (e) {
      if (e instanceof NotFoundError) return null
      throw e
    }
  },

  /** The full value only (see eventRecord). */
  async eventValue(ev: StreamEvent, source: StreamSource): Promise<string | null> {
    return (await streamTimelineApi.eventRecord(ev, source))?.value ?? null
  },
}
