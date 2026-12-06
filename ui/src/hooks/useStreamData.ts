import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { useQueries, useQueryClient, type QueryClient } from '@tanstack/react-query'
import {
  NONE_LANE, streamQueryId, streamTimelineApi,
  type DensityBucket, type DensityResponse, type LaneState, type LaneStatusEvent, type StreamEvent, type StreamQueryParams,
} from '../api/streamTimeline'
import {
  chooseStreamStep, chunkEndFor, chunkStartFor, chunkWidthMs, eventKey, eventTime, laneMode, mergeEvents, streamChunks, wantsEvents,
  MAX_LANES, type View,
} from '../components/stream/streamLayout'
import { useStreamFollow } from './useStreamFollow'
import { streamStatusStore } from '../stores/streamStatus'

export const MAX_EVENT_PAGES = 5
export const LIVE_BUFFER_MAX = 20_000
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
  /**
   * The current time. The CALLER MUST TICK IT (at least once per second, and at least once per step)
   * while `live`: a frozen value keeps the newest chunk looking current, so a chunk fetched while it
   * was the newest (and therefore incomplete) would never be refetched once time moves past it, and
   * new chunks would never be requested. Only its chunk index reaches a cache key, never the value.
   */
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

async function fetchDensityChunk(query: StreamQueryParams, start: number, step: number, signal?: AbortSignal): Promise<DensityChunk> {
  const fetchedAtMs = Date.now()
  const response = await streamTimelineApi.density(query, start, chunkEndFor(start, step, fetchedAtMs), step, signal)
  return { response, fetchedAtMs }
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

/** A refetch result only replaces what is cached if it was fetched no earlier than the cached copy. */
function putIfNewer<T extends { fetchedAtMs: number }>(qc: QueryClient, key: readonly unknown[], next: T): void {
  qc.setQueryData<T>(key, old => (old && old.fetchedAtMs > next.fetchedAtMs ? old : next))
}

/** A pushed event with the time it reached the browser (not its producer timestamp). */
interface LiveEntry { event: StreamEvent; arrivedAt: number }

/**
 * Chunked density and events for the stream timeline, plus the live edge.
 *
 * Cache keys: the density chunk key uses `streamQueryId(query, true)` (pinning refetches density);
 * events and follow use `streamQueryId(query)` (pinning does not). No key contains "now", only a chunk
 * start. `input.nowMs` must be ticked by the caller while live (see StreamDataInput).
 *
 * Live merge: follow events sit in a buffer capped at LIVE_BUFFER_MAX, de-duplicated by event key and
 * pruned once a loaded chunk, fetched after the event arrived, contains it. A reconnect or `available`
 * event refetches the cached chunks from the end of the loaded data, one after another, newest first,
 * as historical data merged by key (a stale response, or one older than the cached copy, is dropped).
 */
export function useStreamData({ query, view, live, widthPx, nowMs }: StreamDataInput): StreamData {
  const qc = useQueryClient()
  const id = query ? streamQueryId(query) : ''
  const densityId = query ? streamQueryId(query, true) : ''
  const step = chooseStreamStep(view.t1 - view.t0, widthPx)
  const chunkStarts = query ? streamChunks(view.t0, view.t1, step, nowMs) : []
  const newest = chunkStartFor(nowMs, step)
  const width = chunkWidthMs(step)
  const settleMs = Math.max(2 * step, 90) * 1000

  // ---- density chunks ----------------------------------------------------------
  const densityResults = useQueries({
    queries: chunkStarts.map(start => ({
      queryKey: densityChunkKey(densityId, step, start),
      queryFn: ({ signal }: { signal: AbortSignal }) => fetchDensityChunk(query!, start, step, signal),
      staleTime: start === newest ? 0 : Infinity,
      gcTime: 10 * 60_000,
      retry: false,
      enabled: query !== null,
    })),
  })

  // ---- live buffer + lane status --------------------------------------------------
  const liveRef = useRef<LiveEntry[]>([])
  const liveKeys = useRef(new Set<string>())
  const [liveVersion, setLiveVersion] = useState(0)
  const [laneStatus, setLaneStatus] = useState<Map<string, LaneState>>(new Map())
  useEffect(() => {
    liveRef.current = []
    liveKeys.current = new Set()
    setLaneStatus(new Map())
    setLiveVersion(v => v + 1)
  }, [id])

  const densityByStart = new Map<number, DensityChunk>()
  chunkStarts.forEach((s, i) => { const d = densityResults[i]?.data; if (d) densityByStart.set(s, d) })
  const densityChunks = [...densityByStart.values()]
  const densityStamp = densityResults.map(r => `${r.dataUpdatedAt}:${r.errorUpdatedAt}`).join(',')
  const merged = useMemo(() => {
    // An event that arrived before the chunk holding its time was fetched is already in that chunk.
    const pending = liveRef.current
      .filter(l => {
        const c = densityByStart.get(chunkStartFor(eventTime(l.event), step))
        return !c || l.arrivedAt >= c.fetchedAtMs
      })
      .map(l => l.event)
    return mergeDensity(densityChunks, pending, step, query?.colourBy != null)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [densityStamp, liveVersion, step, query?.colourBy])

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
  // Events queries stay mounted while density reloads for the same events key (e.g. a lane was pinned).
  const eventsWanted = query !== null && (densityLoaded || wasEventsRef.current) && wantsEvents(visibleTotal, wasEventsRef.current, live)
  const eventStarts = eventsWanted ? chunkStarts.filter(s => s + width > view.t0 && s < view.t1) : []
  const eventsResults = useQueries({
    queries: eventStarts.map(start => ({
      queryKey: eventsChunkKey(id, step, start),
      queryFn: ({ signal }: { signal: AbortSignal }) => fetchEventsChunk(query!, start, step, signal),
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
    return mergeEvents([...lists, liveRef.current.map(l => l.event)]).filter(e => {
      const t = eventTime(e)
      return t >= view.t0 && t < view.t1
    })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [eventsStamp, eventsReady, liveVersion, view.t0, view.t1])

  // ---- prune the live buffer once loaded chunks contain its events -------------------
  useEffect(() => {
    const buf = liveRef.current
    if (buf.length === 0) return
    const eventsByStart = new Map<number, EventsChunk>()
    eventStarts.forEach((s, i) => { const d = eventsResults[i]?.data; if (d) eventsByStart.set(s, d) })
    const kept = buf.filter(l => {
      const start = chunkStartFor(eventTime(l.event), step)
      const d = densityByStart.get(start)
      if (!d || l.arrivedAt >= d.fetchedAtMs) return true
      const e = eventsByStart.get(start)
      return !!e && l.arrivedAt >= e.fetchedAtMs
    })
    if (kept.length === buf.length) return
    for (const l of buf) if (!kept.includes(l)) liveKeys.current.delete(eventKey(l.event))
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
  const latest = useRef({ query, id, densityId, step })
  latest.current = { query, id, densityId, step }
  useEffect(() => {
    generation.current += 1               // a step or key change drops any refetch still in flight
    return () => { generation.current += 1 }   // ... and so does unmount
  }, [id, densityId, step])

  const refetchGap = useCallback(async () => {
    const { query: q, id: eid, densityId: did, step: s } = latest.current
    if (!q) return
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
          const chunk = await fetchDensityChunk(q, start, s)
          if (token !== generation.current) return
          putIfNewer(qc, densityChunkKey(did, s, start), chunk)
          delivered += 1
        }
        if (qc.getQueryData(eventsChunkKey(eid, s, start))) {
          const chunk = await fetchEventsChunk(q, start, s)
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

  const { connected } = useStreamFollow(live && query ? streamTimelineApi.followUrl(query) : null, {
    onEvent: e => {
      const k = eventKey(e)
      if (liveKeys.current.has(k)) return
      liveKeys.current.add(k)
      const buf = liveRef.current
      buf.push({ event: e, arrivedAt: Date.now() })
      if (buf.length > LIVE_BUFFER_MAX) {
        for (const dropped of buf.splice(0, buf.length - LIVE_BUFFER_MAX)) liveKeys.current.delete(eventKey(dropped.event))
      }
      setLiveVersion(v => v + 1)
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
    lanes,
    other: merged.other ? { total: otherTotal, values: merged.other.values, buckets: merged.other.buckets } : null,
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
