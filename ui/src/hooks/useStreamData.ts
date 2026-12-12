import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { useQueries, useQueryClient, type QueryClient } from '@tanstack/react-query'
import {
  dimKeyOf, NONE_LANE, serverDimmed, streamEventsQueryId, streamQueryId, streamTimelineApi,
  type DensityBucket, type DensityResponse, type LaneState, type LaneStatusEvent, type StreamEvent, type StreamQueryParams,
} from '../api/streamTimeline'
import {
  capLanes, chooseStreamStep, chunkEndFor, chunkStartFor, chunkWidthMs, eventKey, eventsInRange, eventTime, laneMode, mergeEvents, mergeSortedEvents,
  SortedLiveEvents, streamChunks, wantsEvents, MAX_LANES, type LaneTotal, type LiveEntry, type View,
} from '../components/stream/streamLayout'
import { useStreamFollow } from './useStreamFollow'
import { streamStatusStore } from '../stores/streamStatus'

export const MAX_EVENT_PAGES = 5
export const LIVE_BUFFER_MAX = 20_000
/** Bound of the overflow density counters (lane x colour x second). */
const OVERFLOW_MAX = 50_000
/** The newest density chunk is refetched at most this often because the live buffer overflowed. */
const REFRESH_MIN_MS = 30_000
/** A failed chunk is retried at most this often (and only once per step tick). */
const MIN_RETRY_MS = 5_000

export const densityChunkKey = (queryId: string, step: number, chunkStart: number) =>
  ['stream', 'density', queryId, step, chunkStart] as const
export const eventsChunkKey = (queryId: string, step: number, chunkStart: number) =>
  ['stream', 'events', queryId, step, chunkStart] as const

export interface DensityChunk { response: DensityResponse; fetchedAtMs: number }
export interface EventsChunk { events: StreamEvent[]; truncated: boolean; fetchedAtMs: number }

export interface MergedDensity {
  lanes: Map<string, { pinned: boolean; buckets: DensityBucket[] }>
  other: { values: number; buckets: DensityBucket[] } | null
  /** Events in the loaded chunks with no entity of the lanes / colour type; null when no chunk reports it. */
  unattributed: number | null
}

/** Live events counted without keeping the event itself (the live buffer overflowed); t is whole seconds. */
export interface LiveCount { lane: string; colour: string | null; t: number; count: number }

/**
 * Chunks never overlap. `live` and `overflow` must hold only what the loaded chunks do not already
 * contain: the caller filters per covering chunk by ARRIVAL time (an event that reached the browser
 * before its chunk was fetched is in that chunk). There is deliberately no global producer-time cutoff:
 * that hid recent live events whenever an older chunk was refetched after them.
 * (Deviation from the plan, which cut off at the newest fetch time.)
 */
export function mergeDensity(chunks: DensityChunk[], live: StreamEvent[], stepSeconds: number, withColour: boolean,
                             overflow: LiveCount[] = [], allowed: ReadonlySet<string> | null = null): MergedDensity {
  const lanes = new Map<string, { pinned: boolean; byT: Map<number, DensityBucket> }>()
  const other = new Map<number, DensityBucket>()
  const addTo = (m: Map<number, DensityBucket>, b: DensityBucket) => {
    const prev = m.get(b.t)
    if (!prev) { m.set(b.t, b); return }
    const byColour = { ...prev.byColour }
    for (const [k, n] of Object.entries(b.byColour)) byColour[k] = (byColour[k] ?? 0) + n
    m.set(b.t, { t: b.t, count: prev.count + b.count, byColour })
  }
  let otherValues = 0
  let folds = false
  let unattributed: number | null = null
  for (const c of chunks) {
    const u = c.response.unattributed
    if (typeof u === 'number') unattributed = (unattributed ?? 0) + u
    let foldedHere = 0
    for (const l of c.response.lanes) {
      if (allowed && !l.pinned && !allowed.has(l.lane)) {   // a lane outside the keep set: `other` in every chunk
        foldedHere += 1
        for (const b of l.buckets) addTo(other, b)
        continue
      }
      const entry = lanes.get(l.lane) ?? { pinned: l.pinned, byT: new Map() }
      entry.pinned = entry.pinned || l.pinned
      for (const b of l.buckets) entry.byT.set(b.t, b)
      lanes.set(l.lane, entry)
    }
    if (c.response.other || foldedHere > 0) {
      folds = true
      otherValues = Math.max(otherValues, (c.response.other?.values ?? 0) + foldedHere)
      for (const b of c.response.other?.buckets ?? []) addTo(other, b)
    }
  }
  const stepMs = stepSeconds * 1000
  const adds: LiveCount[] = [
    ...live.map(e => ({ lane: e.lane, colour: e.colour, t: eventTime(e), count: 1 })),
    ...overflow,
  ]
  for (const e of adds) {
    const bucketT = Math.floor(e.t / stepMs) * stepMs
    let target: Map<number, DensityBucket>
    const lane = lanes.get(e.lane)
    if (lane) target = lane.byT
    else if (lanes.size < MAX_LANES && (!allowed || allowed.has(e.lane))) {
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
      byColour[c] = (byColour[c] ?? 0) + e.count
    }
    target.set(bucketT, { t: bucketT, count: (prev?.count ?? 0) + e.count, byColour })
  }
  const sorted = (m: Map<number, DensityBucket>) => [...m.values()].sort((a, b) => a.t - b.t)
  return {
    lanes: new Map([...lanes].map(([k, v]) => [k, { pinned: v.pinned, buckets: sorted(v.byT) }])),
    other: other.size || otherValues || folds ? { values: otherValues, buckets: sorted(other) } : null,
    unattributed,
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
  /**
   * The current time. The CALLER MUST TICK IT (at least once per second, and at least once per step)
   * while `live`: a frozen value keeps the newest chunk looking current, so a chunk fetched while it
   * was the newest (and therefore incomplete) would never be refetched once time moves past it, and
   * new chunks would never be requested. Only its chunk index reaches a cache key, never the value.
   */
  nowMs: number
  /**
   * The lanes the page shows for these totals (in the window), after its pins, hidden lanes, manual and automatic order
   * and `capLanes`. The density keep set is taken from them (minus pinned). Default: `defaultShownLanes(query.pinned)`.
   * Read when the keep set is fixed, not on every render.
   */
  shownLanes?: (totals: LaneTotal[]) => string[]
  /** Lanes the page hides: never folded into `other` while a keep set applies (the page drops them itself). */
  hiddenLanes?: readonly string[]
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
  /** The step of the view: what is being loaded, and what chunk starts and failed chunks refer to. */
  step: number
  /** The step of the buckets in `lanes` and `other`: the previous step's while `stale` (P3). */
  bucketStep: number
  /** The lanes still show the previous step's density while the new step loads (P3). */
  stale: boolean
  lanes: LaneData[]
  other: { total: number; values: number; buckets: DensityBucket[] } | null
  /** Events in the loaded range with no entity of the lanes / colour type (an `entity:<type>` dimension); null otherwise. */
  unattributed: number | null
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

/*
 * fetchedAtMs is taken when the request STARTS. An event recorded during the request can therefore be
 * in the response and also counted from the live buffer (arrival >= fetchedAtMs). Exact counts need a
 * server watermark (density `asOf` against `recordedAt`); tracked as a backend follow-up.
 */
async function fetchDensityChunk(query: StreamQueryParams, start: number, step: number, keep: readonly string[],
                                 signal?: AbortSignal): Promise<DensityChunk> {
  const fetchedAtMs = Date.now()
  const response = await streamTimelineApi.density(query, start, chunkEndFor(start, step, fetchedAtMs), step, signal, keep)
  return { response, fetchedAtMs }
}

/**
 * The page's default lane order when it passes no `shownLanes`: pinned first (in pin order), then by total, then by
 * name, capped by `capLanes`.
 */
export function defaultShownLanes(pinned: readonly string[]): (totals: LaneTotal[]) => string[] {
  const pinOrder = new Map(pinned.map((p, i) => [p, i]))
  return totals => capLanes([...totals].sort((a, b) =>
    (pinOrder.get(a.lane) ?? Infinity) - (pinOrder.get(b.lane) ?? Infinity)
    || b.total - a.total
    || (a.lane < b.lane ? -1 : a.lane > b.lane ? 1 : 0)).map(l => l.lane)).visible
}

/**
 * The keep set for the lanes the page shows: `shown` minus the pinned ones (sent as `pinned`), in shown order, cut so
 * that pinned and kept values together stay within MAX_LANES (the server's limit); sorted.
 */
export function keepFor(shown: readonly string[], pinned: readonly string[]): string[] {
  const pins = new Set(pinned)
  return shown.filter(l => !pins.has(l)).slice(0, Math.max(0, MAX_LANES - pins.size)).sort()
}

async function fetchEventsChunk(query: StreamQueryParams, start: number, step: number, signal?: AbortSignal): Promise<EventsChunk> {
  const fetchedAtMs = Date.now()
  const end = chunkEndFor(start, step, fetchedAtMs)
  const all: StreamEvent[] = []
  let cursor: string | null = null
  for (let page = 0; page < MAX_EVENT_PAGES; page++) {
    const res = await streamTimelineApi.events(query, start, end, { limit: 2000, cursor }, signal)
    all.push(...res.events)
    if (!res.hasMore) return { events: all, truncated: false, fetchedAtMs }
    cursor = res.cursor
  }
  return { events: all, truncated: true, fetchedAtMs }
}

/** Whatever fetch of a key finishes last, the copy fetched latest wins (a gap refetch races useQuery fetches). */
function keepNewer<T extends { fetchedAtMs: number }>(qc: QueryClient, key: readonly unknown[], res: T): T {
  const old = qc.getQueryData<T>(key)
  return old && old.fetchedAtMs > res.fetchedAtMs ? old : res
}

/** A refetch result only replaces what is cached if it was fetched no earlier than the cached copy. */
function putIfNewer<T extends { fetchedAtMs: number }>(qc: QueryClient, key: readonly unknown[], next: T): void {
  qc.setQueryData<T>(key, old => (old && old.fetchedAtMs > next.fetchedAtMs ? old : next))
}

/*
 * Known limits, accepted. m1: a chunk fetched around a step/epoch change can hold an event that the
 * live buffer also counted (the arrival rule compares against the chunk's own fetch start). m2: an event
 * re-sent after it was folded into the overflow counters or pruned is counted again; follow does not
 * replay, so this only follows a server-side duplicate. Both clear at the next refetch of the chunk.
 */
/**
 * Chunked density and events for the stream timeline, plus the live edge.
 *
 * Cache keys: the density chunk key uses `streamQueryId(query, true, keep)` (pinning refetches density);
 * events and follow use `streamEventsQueryId(query)`: not pinning, but the dim chips, which the server judges
 * per event (`dimmed`). No key contains "now", only a chunk start. `input.nowMs` must be ticked by the caller
 * while live (see StreamDataInput).
 *
 * A dim change keeps everything else: the live buffer, events mode and, until the new chunks answer, the
 * previous dim chips' events as placeholders (their `dimmed` answers other chips, so `serverDimmed` ignores it
 * and the browser judges them). Density keys do not change, but live, once follow reopens with the new chips,
 * the reconnect gap is refetched (density and events) as after any reconnect.
 *
 * Live merge: follow events sit in a buffer capped at LIVE_BUFFER_MAX, de-duplicated by event key and
 * pruned once a loaded chunk, fetched after the event arrived, contains it. A reconnect or `available`
 * event refetches the cached chunks from the end of the loaded data, one after another, newest first,
 * as historical data merged by key (a stale response, or one older than the cached copy, is dropped).
 *
 * Keep: /density ranks lanes per chunk, so a lane near 50th can be a lane in one chunk and folded into `other` in the
 * next (a gap, a low total). Once every chunk of the view has answered and one returned `other`, the lanes the page shows
 * (`input.shownLanes`, minus pinned: `keepFor`) become the keep set of this (density query, step): every chunk of the
 * view is fetched once more with `keep=`, and chunks loaded later (pans) use it too. While it applies, only pinned, kept
 * and hidden lanes are lanes: a lane a chunk returns in a kept lane's free slot is folded into `other` client-side, so a
 * lane is a lane in every chunk or in none. It is never recomputed from the kept answers. A hide or unhide recomputes it
 * once from the first pass's cached chunks (one round of requests; none when it is unchanged); a new query or step starts
 * without it. Without a fold no `keep` is sent and keys are as before. The first pass stays drawn until the kept chunks
 * answer (P3).
 */
export function useStreamData({ query, view, live, widthPx, nowMs, shownLanes, hiddenLanes }: StreamDataInput): StreamData {
  const qc = useQueryClient()
  /** The query without dim chips or pinning: the live buffer and events mode belong to it. */
  const baseId = query ? streamQueryId(query) : ''
  const id = query ? streamEventsQueryId(query) : ''
  const dimKey = query ? dimKeyOf(query.hide) : ''
  const step = chooseStreamStep(view.t1 - view.t0, widthPx)
  /** The density query without keep; the keep set belongs to it and to the step. */
  const foldId = query ? streamQueryId(query, true) : ''
  const hiddenKey = JSON.stringify([...(hiddenLanes ?? [])].sort())
  const [keepState, setKeepState] = useState<{ foldId: string; step: number; hiddenKey: string; keep: string[] } | null>(null)
  const keep = keepState && keepState.foldId === foldId && keepState.step === step ? keepState.keep : null
  const densityId = query ? streamQueryId(query, true, keep ?? []) : ''
  const chunkStarts = query ? streamChunks(view.t0, view.t1, step, nowMs) : []
  const newest = chunkStartFor(nowMs, step)
  const width = chunkWidthMs(step)
  const settleMs = Math.max(2 * step, 90) * 1000

  // ---- density chunks ----------------------------------------------------------
  const densityResults = useQueries({
    queries: chunkStarts.map(start => ({
      queryKey: densityChunkKey(densityId, step, start),
      queryFn: async ({ signal }: { signal: AbortSignal }) =>
        keepNewer(qc, densityChunkKey(densityId, step, start), await fetchDensityChunk(query!, start, step, keep ?? [], signal)),
      staleTime: start === newest ? 0 : Infinity,
      gcTime: 10 * 60_000,
      retry: false,
      enabled: query !== null,
    })),
  })

  // ---- live buffer + lane status --------------------------------------------------
  const liveRef = useRef<LiveEntry[]>([])
  const liveSeq = useRef(0)
  const liveSorter = useRef(new SortedLiveEvents())
  const liveKeys = useRef(new Set<string>())
  /** Events pushed out of the capped buffer, kept as per-(lane, colour, second) counts so density stays complete. */
  const overflowRef = useRef(new Map<string, LiveCount & { arrivedAt: number }>())
  const [liveVersion, setLiveVersion] = useState(0)
  const [laneStatus, setLaneStatus] = useState<Map<string, LaneState>>(new Map())
  useEffect(() => {
    liveRef.current = []
    liveKeys.current = new Set()
    overflowRef.current = new Map()
    setLaneStatus(new Map())
    setLiveVersion(v => v + 1)
  }, [baseId])

  const densityByStart = new Map<number, DensityChunk>()
  chunkStarts.forEach((s, i) => { const d = densityResults[i]?.data; if (d) densityByStart.set(s, d) })
  const densityLoaded = densityResults.length > 0 && densityResults.every(r => r.data || r.error)

  // Keep: once every chunk of the view answered and one folded lanes into `other`, fix the keep set (see above).
  const keepFromFirstPass = (chunks: DensityChunk[]): string[] => {
    const first = mergeDensity(chunks, [], step, false)
    const totals = [...first.lanes].map(([lane, l]) => ({ lane, total: totalInView(l.buckets, view, step) }))
    return keepFor((shownLanes ?? defaultShownLanes(query!.pinned))(totals), query!.pinned)
  }
  let foldKeep: string[] | null = null
  if (query && keep === null && densityLoaded && [...densityByStart.values()].some(c => c.response.other)) {
    foldKeep = keepFromFirstPass([...densityByStart.values()])
  }
  const foldKeepKey = foldKeep ? JSON.stringify(foldKeep) : ''
  useEffect(() => {
    if (foldKeep) setKeepState({ foldId, step, hiddenKey, keep: foldKeep })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [foldKeepKey, foldId, step])
  // A hide or unhide changes the lanes shown, so the keep set is computed once more, from the first pass's chunks (still
  // cached under the key without keep). When one of them is gone (a chunk loaded by a pan under keep, or evicted), the
  // keep set is dropped and the view starts again from a first pass.
  const hiddenChanged = query !== null && keep !== null && keepState!.hiddenKey !== hiddenKey
  useEffect(() => {
    if (!hiddenChanged) return
    const first = chunkStarts.map(st => qc.getQueryData<DensityChunk>(densityChunkKey(foldId, step, st)))
    if (first.every(c => c !== undefined)) setKeepState({ foldId, step, hiddenKey, keep: keepFromFirstPass(first as DensityChunk[]) })
    else setKeepState(null)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [hiddenChanged, hiddenKey])

  // P3: a new step (a zoom), or the keep set's refetch, keeps drawing the last complete density of the same query,
  // at its own step, until every chunk has answered; the two are never merged. The view and the live
  // events are applied to the held chunks as usual, so it follows the new view.
  const lastComplete = useRef<{ foldId: string; densityId: string; step: number; chunks: Map<number, DensityChunk> } | null>(null)
  if (query && densityLoaded) lastComplete.current = { foldId, densityId, step, chunks: densityByStart }
  const held = query && !densityLoaded && lastComplete.current && lastComplete.current.foldId === foldId
    && (lastComplete.current.step !== step || lastComplete.current.densityId !== densityId) ? lastComplete.current : null
  const shownStep = held ? held.step : step
  const shownChunks = held ? held.chunks : densityByStart
  const densityChunks = [...shownChunks.values()]
  /** An event that arrived before the chunk holding its time was fetched is already in that chunk. */
  const inLoadedChunk = (t: number, arrivedAt: number) => {
    const c = densityByStart.get(chunkStartFor(t, step))
    return !!c && arrivedAt < c.fetchedAtMs
  }
  const inShownChunk = (t: number, arrivedAt: number) => {
    const c = shownChunks.get(chunkStartFor(t, shownStep))
    return !!c && arrivedAt < c.fetchedAtMs
  }
  // While a keep set applies to the drawn step, only pinned, kept (and hidden) lanes are lanes; any other lane a chunk
  // returns (a filler that took a kept lane's free slot) goes to `other`, in every chunk alike.
  const allowed = query && keep && shownStep === step ? new Set([...keep, ...query.pinned, ...(hiddenLanes ?? [])]) : null
  const allowedKey = allowed ? JSON.stringify([...allowed].sort()) : ''
  const densityStamp = densityResults.map(r => `${r.dataUpdatedAt}:${r.errorUpdatedAt}`).join(',')
  const heldStamp = held ? [...held.chunks].map(([s, c]) => `${s}:${c.fetchedAtMs}`).join(',') : ''
  const merged = useMemo(() => {
    const pending = liveRef.current.filter(l => !inShownChunk(eventTime(l.event), l.arrivedAt)).map(l => l.event)
    const extra = [...overflowRef.current.values()].filter(o => !inShownChunk(o.t, o.arrivedAt))
    return mergeDensity(densityChunks, pending, shownStep, query?.colourBy != null, extra, allowed)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [densityStamp, heldStamp, liveVersion, shownStep, query?.colourBy, allowedKey])

  const laneTotals = new Map<string, number>()
  let visibleTotal = 0
  for (const [lane, l] of merged.lanes) {
    const n = totalInView(l.buckets, view, shownStep)
    laneTotals.set(lane, n)
    visibleTotal += n
  }
  const otherTotal = merged.other ? totalInView(merged.other.buckets, view, shownStep) : 0
  visibleTotal += otherTotal

  // ---- events chunks ---------------------------------------------------------------
  // The displayed mode, separate from "all events chunks loaded": a chunk loading at a boundary must not
  // flip it (hysteresis) or unmount the events queries. It is valid only for the step and events key that
  // set it, so zooming to another step starts from density.
  const modeRef = useRef({ on: false, step, id: baseId })
  const stickyOn = modeRef.current.on && modeRef.current.step === step && modeRef.current.id === baseId
  const thresholdOk = wantsEvents(visibleTotal, stickyOn, live)
  const eventsWanted = query !== null && (densityLoaded || stickyOn) && thresholdOk
  const eventStarts = eventsWanted ? chunkStarts.filter(s => s + width > view.t0 && s < view.t1) : []
  // The last events key whose chunks all loaded: after a dim change its chunks stand in until the new ones answer.
  const lastLoaded = useRef<{ baseId: string; id: string } | null>(null)
  const placeholderId = lastLoaded.current && lastLoaded.current.baseId === baseId && lastLoaded.current.id !== id
    ? lastLoaded.current.id : null
  const eventsResults = useQueries({
    queries: eventStarts.map(start => ({
      queryKey: eventsChunkKey(id, step, start),
      queryFn: async ({ signal }: { signal: AbortSignal }) =>
        keepNewer(qc, eventsChunkKey(id, step, start), await fetchEventsChunk(query!, start, step, signal)),
      placeholderData: placeholderId === null ? undefined
        : () => qc.getQueryData<EventsChunk>(eventsChunkKey(placeholderId, step, start)),
      staleTime: start === newest ? 0 : Infinity,
      gcTime: 10 * 60_000,
      retry: false,
    })),
  })
  const eventsReady = eventsWanted && eventsResults.length > 0
    && eventsResults.every(r => r.data && !r.data.truncated && !r.error)
  if (eventsReady && eventsResults.every(r => !r.isPlaceholderData)) lastLoaded.current = { baseId, id }
  const eventsBad = eventsResults.some(r => r.error || r.data?.truncated)
  if (eventsReady) modeRef.current = { on: true, step, id: baseId }
  else if (!thresholdOk || eventsBad || !stickyOn) modeRef.current = { on: false, step, id: baseId }
  const eventsStamp = `${id}|` + eventsResults.map(r => `${r.dataUpdatedAt}:${r.errorUpdatedAt}:${r.isPlaceholderData ? 'p' : ''}`).join(',')
  // I4: sort keys are cached per event (streamLayout), the chunks are merged only when a chunk changes,
  // the live buffer is merged incrementally per bump, and the view is a binary-searched slice (the 1 s
  // live tick moves only the slice).
  const chunkEvents = useMemo(() => (eventsReady ? mergeEvents(eventsResults.map(r => r.data?.events ?? [])) : []),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [eventsStamp, eventsReady])
  const liveSorted = useMemo(() => (eventsReady ? liveSorter.current.update(liveRef.current) : []),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [liveVersion, eventsReady])
  // A live event judged by other dim chips (received before a dim change) gives way to its chunk copy judged by these.
  const allEvents = useMemo(() => mergeSortedEvents(chunkEvents, liveSorted,
    (a, b) => serverDimmed(b, dimKey) === undefined && serverDimmed(a, dimKey) !== undefined), [chunkEvents, liveSorted, dimKey])
  const events = useMemo(() => (eventsReady ? eventsInRange(allEvents, view.t0, view.t1) : []), [eventsReady, allEvents, view.t0, view.t1])

  // ---- prune the live buffer once loaded chunks contain its events -------------------
  useEffect(() => {
    const buf = liveRef.current
    if (buf.length === 0 && overflowRef.current.size === 0) return
    const eventsByStart = new Map<number, EventsChunk>()
    eventStarts.forEach((st, i) => { const d = eventsResults[i]?.data; if (d) eventsByStart.set(st, d) })
    let changed = false
    const kept: LiveEntry[] = []
    for (const l of buf) {
      const t = eventTime(l.event)
      const e = eventsByStart.get(chunkStartFor(t, step))
      if (inLoadedChunk(t, l.arrivedAt) && (!e || l.arrivedAt < e.fetchedAtMs)) {
        liveKeys.current.delete(eventKey(l.event))
        changed = true
      } else kept.push(l)
    }
    for (const [k, o] of overflowRef.current) {
      if (inLoadedChunk(o.t, o.arrivedAt)) { overflowRef.current.delete(k); changed = true }
    }
    if (!changed) return
    liveRef.current = kept
    setLiveVersion(v => v + 1)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [densityStamp, eventsStamp, step])

  // ---- settle: a chunk fetched before its end + settle margin may lack its last buckets ----
  // Complete = fetched at least settleMs after the chunk's end. One refetch once now passes that point;
  // after a failure, again only after MIN_RETRY_MS since errorUpdatedAt and once a step tick has passed.
  const densityRef = useRef(densityResults)
  densityRef.current = densityResults
  const eventsResRef = useRef(eventsResults)
  eventsResRef.current = eventsResults
  const attempted = useRef(new Map<string, string>())
  const unsettled = [
    ...chunkStarts.map((s, i) => ['d', s, i, densityResults[i]] as const),
    ...eventStarts.map((s, i) => ['e', s, i, eventsResults[i]] as const),
  ]
    .filter(([, s, , r]) => r?.data && !r.isFetching && nowMs >= s + width + settleMs && r.data.fetchedAtMs < s + width + settleMs)
    .map(([k, s, i, r]) => `${k}:${s}:${i}:${r!.dataUpdatedAt}:${r!.errorUpdatedAt}`)
    .join(',')
  const nowStep = Math.floor(nowMs / (step * 1000))
  useEffect(() => {
    if (!unsettled) return
    for (const token of unsettled.split(',')) {
      const [kind, start, i, dataAt, errorAt] = token.split(':')
      const attemptId = `${densityId}|${id}|${step}|${kind}|${start}`
      const state = `${dataAt}:${errorAt}`
      if (attempted.current.get(attemptId) === state) continue                              // already retried this state
      if (errorAt !== '0' && Date.now() - Number(errorAt) < Math.max(step * 1000, MIN_RETRY_MS)) continue   // failed recently
      attempted.current.set(attemptId, state)
      const list = kind === 'd' ? densityRef.current : eventsResRef.current
      void list[Number(i)]?.refetch()
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [unsettled, nowStep])

  // ---- follow: gap refetch -------------------------------------------------------------
  const generation = useRef(0)
  const latest = useRef({ query, id, densityId, step, keep })
  latest.current = { query, id, densityId, step, keep }
  const abortRef = useRef<AbortController | null>(null)
  const gapRunning = useRef(false)
  useEffect(() => {
    // A step or key change drops any refetch still in flight (and its requests), and forgets settle attempts.
    generation.current += 1
    abortRef.current?.abort()
    attempted.current.clear()
    return () => {                        // ... and so does unmount
      generation.current += 1
      abortRef.current?.abort()
    }
  }, [id, densityId, step])

  const gapOnce = useCallback(async () => {
    const { query: q, id: eid, densityId: did, step: s, keep: k } = latest.current
    if (!q) return
    const ac = new AbortController()
    abortRef.current = ac
    const token = ++generation.current
    const w = chunkWidthMs(s)
    const dKeys = qc.getQueriesData<DensityChunk>({ queryKey: ['stream', 'density', did, s] })
    // From the end of the loaded data (not "now − a bit"): the chunk holding the newest loaded bucket.
    let loadedUpTo = -Infinity
    for (const [key, data] of dKeys) {
      if (data) loadedUpTo = Math.max(loadedUpTo, Math.min(data.fetchedAtMs, (key[4] as number) + w))
    }
    if (!Number.isFinite(loadedUpTo)) return        // nothing loaded: the chunk queries load it themselves
    const from = chunkStartFor(loadedUpTo - 1, s)
    const starts = new Set<number>()
    for (const [key, data] of dKeys) if (data && (key[4] as number) >= from) starts.add(key[4] as number)
    for (const [key, data] of qc.getQueriesData<EventsChunk>({ queryKey: ['stream', 'events', eid, s] })) {
      if (data && (key[4] as number) >= from) starts.add(key[4] as number)
    }
    // One request at a time, newest first: the server serialises catalog reads.
    let delivered = 0
    for (const start of [...starts].sort((a, b) => b - a)) {
      try {
        if (qc.getQueryData(densityChunkKey(did, s, start))) {
          const chunk = await fetchDensityChunk(q, start, s, k ?? [], ac.signal)
          if (token !== generation.current) return
          putIfNewer(qc, densityChunkKey(did, s, start), chunk)
          delivered += 1
        }
        if (qc.getQueryData(eventsChunkKey(eid, s, start))) {
          const chunk = await fetchEventsChunk(q, start, s, ac.signal)
          if (token !== generation.current) return
          putIfNewer(qc, eventsChunkKey(eid, s, start), chunk)
          delivered += 1
        }
      } catch {
        if (token !== generation.current) return
        if (delivered === 0) return   // nothing fetched; the next reconnect retries
        break                         // an older window failed: keep the newer ones already delivered
      }
    }
  }, [qc])

  // A reconnect is followed by `available`: a trigger during a run is remembered and run once more
  // after it, so a failed first run is retried instead of losing the second trigger.
  const gapRerun = useRef(false)
  const refetchGap = useCallback(async () => {
    if (gapRunning.current) { gapRerun.current = true; return }
    gapRunning.current = true
    try {
      await gapOnce()
      if (gapRerun.current) { gapRerun.current = false; await gapOnce() }
    } finally {
      gapRunning.current = false
      gapRerun.current = false
    }
  }, [gapOnce])

  // m4: one re-merge per animation frame however many events were pushed in it (timer fallback without rAF).
  const bumpPending = useRef(false)
  const bumpHandle = useRef<{ raf?: number; timer?: number }>({})
  const scheduleBump = useCallback(() => {
    if (bumpPending.current) return
    bumpPending.current = true
    const run = () => { bumpPending.current = false; setLiveVersion(v => v + 1) }
    if (typeof requestAnimationFrame === 'function') bumpHandle.current.raf = requestAnimationFrame(run)
    else bumpHandle.current.timer = window.setTimeout(run, 16)
  }, [])
  useEffect(() => () => {
    if (bumpHandle.current.raf !== undefined && typeof cancelAnimationFrame === 'function') cancelAnimationFrame(bumpHandle.current.raf)
    window.clearTimeout(bumpHandle.current.timer)
  }, [])

  // I1': counters are bounded, so a very high key cardinality would still lose density. When the buffer
  // first overflows, or the counters pass 80 % of their cap, refetch the newest density chunk (at most once
  // per REFRESH_MIN_MS); the prune then drops the buffer entries and counters it now contains.
  const lastRefresh = useRef(-Infinity)
  const refreshNewest = useCallback(() => {
    const now = Date.now()
    const { query: q, densityId: did, step: s } = latest.current
    if (!q || now - lastRefresh.current < REFRESH_MIN_MS) return
    lastRefresh.current = now
    void qc.refetchQueries({ queryKey: densityChunkKey(did, s, chunkStartFor(now, s)) })
  }, [qc])

  // A dim change reconnects follow with the new chips. Events published while it reconnected are in neither the loaded
  // chunks nor the live buffer, so once the connection with these chips first opens, the gap is refetched like after any
  // reconnect: density and events from the end of the loaded data.
  const dimGap = useRef({ baseId, dimKey, pending: false })
  if (dimGap.current.baseId !== baseId || dimGap.current.dimKey !== dimKey) {
    dimGap.current = { baseId, dimKey, pending: live && dimGap.current.baseId === baseId }
  }
  const { connected } = useStreamFollow(live && query ? streamTimelineApi.followUrl(query) : null, {
    onOpen: ({ first, dimKey: opened }) => {
      if (!first || !dimGap.current.pending || opened !== dimGap.current.dimKey) return
      dimGap.current.pending = false
      void refetchGap()
    },
    onEvent: e => {
      const k = eventKey(e)
      if (liveKeys.current.has(k)) return
      liveKeys.current.add(k)
      const buf = liveRef.current
      buf.push({ event: e, arrivedAt: Date.now(), seq: liveSeq.current++ })
      if (buf.length > LIVE_BUFFER_MAX) {
        const overflow = overflowRef.current
        const firstOverflow = overflow.size === 0
        for (const d of buf.splice(0, buf.length - LIVE_BUFFER_MAX)) {
          liveKeys.current.delete(eventKey(d.event))
          // Keep its density contribution: bounded by lanes x colours x seconds, oldest dropped past the cap.
          const sec = Math.floor(eventTime(d.event) / 1000) * 1000
          const k = `${d.event.lane}\u0000${d.event.colour ?? ''}\u0000${sec}`
          const prev = overflow.get(k)
          overflow.set(k, { lane: d.event.lane, colour: d.event.colour, t: sec, count: (prev?.count ?? 0) + 1,
            arrivedAt: Math.max(prev?.arrivedAt ?? 0, d.arrivedAt) })
        }
        while (overflow.size > OVERFLOW_MAX) overflow.delete(overflow.keys().next().value as string)
        if (firstOverflow || overflow.size >= OVERFLOW_MAX * 0.8) refreshNewest()
      }
      scheduleBump()
    },
    onLaneStatus: (s: LaneStatusEvent) => setLaneStatus(prev => new Map(prev).set(s.topic, s.state)),
    onReconnect: () => { void refetchGap() },
  })

  // ---- recovery: refetch errored chunks when the catalog answers again -----------------
  const refetchErrored = useCallback(() => {
    void qc.refetchQueries({ queryKey: ['stream'], type: 'active', predicate: q => q.state.status === 'error' }, { cancelRefetch: false })
  }, [qc])
  useEffect(() => {
    let wasAvailable = streamStatusStore.state.available
    const sub = streamStatusStore.subscribe(() => {
      const available = streamStatusStore.state.available
      if (available && !wasAvailable) refetchErrored()
      wasAvailable = available
    })
    return () => sub.unsubscribe()
  }, [refetchErrored])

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

  return {
    step,
    bucketStep: shownStep,
    stale: held !== null,
    lanes,
    other: merged.other ? { total: otherTotal, values: merged.other.values, buckets: merged.other.buckets } : null,
    unattributed: merged.unattributed,
    events,
    visibleTotal,
    eventsMode: eventsReady,
    loading: densityResults.some(r => r.isLoading) || eventsResults.some(r => r.isLoading),
    error: firstError,
    failedChunks: [...new Set(failed)],
    retry: refetchErrored,
    connected,
    laneStatus,
  }
}
