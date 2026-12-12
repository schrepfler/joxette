// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import {
  dimKeyOf, serverDimmed, streamQueryId, streamTimelineApi, StreamUnavailableError,
  type DensityResponse, type FilterChip, type StreamEvent, type StreamQueryParams,
} from '../api/streamTimeline'
import { densityChunkKey, LIVE_BUFFER_MAX, mergeDensity, totalInView, useStreamData, type StreamDataInput } from './useStreamData'
import { chunkStartFor, chunkWidthMs, shownLanes, type LaneTotal } from '../components/stream/streamLayout'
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
  it('merges chunks and adds the pending live events, by lane and colour, plus overflow counts', () => {
    const merged = mergeDensity([
      { response: density({ a: [0, 15_000] }), fetchedAtMs: 20_000 },
      { response: density({ b: [W] }), fetchedAtMs: 40_000 },
    ], [event('a', 45_000, 2), event('c', 46_000, 3)], STEP, true)   // the hook passes only events no chunk contains
    expect(merged.lanes.get('a')!.buckets.map(b => [b.t, b.count])).toEqual([[0, 1], [15_000, 1], [45_000, 1]])
    expect(merged.lanes.get('c')!.buckets[0].byColour).toEqual({ '0': 1 })
    expect(totalInView(merged.lanes.get('a')!.buckets, { t0: 15_000, t1: 50_000 }, STEP)).toBe(2)   // [0, 15 s) ends at t0
    const withOverflow = mergeDensity([], [], STEP, true, [{ lane: 'z', colour: '1', t: 31_000, count: 7 }])
    expect(withOverflow.lanes.get('z')!.buckets).toEqual([{ t: 30_000, count: 7, byColour: { '1': 7 } }])
    expect(totalInView(merged.lanes.get('a')!.buckets, { t0: 10_000, t1: 50_000 }, STEP)).toBe(3)   // a partly visible bucket counts
  })
})

describe('mergeDensity: unattributed', () => {
  it('sums unattributed across chunks, null when no chunk reports it', () => {
    const r = (u: number | null) => ({ response: density({}, { unattributed: u }), fetchedAtMs: 0 })
    expect(mergeDensity([r(2), r(3)], [], 60, false).unattributed).toBe(5)
    expect(mergeDensity([r(2), r(null)], [], 60, false).unattributed).toBe(2)
    expect(mergeDensity([r(null)], [], 60, false).unattributed).toBeNull()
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
    const id = streamQueryId(Q, true)   // density keys include the pinned lanes
    expect(qc.getQueryData(densityChunkKey(id, STEP, chunkStartFor(NOW, STEP)))).toBeDefined()
    const calls = spy.mock.calls.length
    rerender({ ...input, nowMs: NOW + 5_000, view: { t0: VIEW.t0 + 5_000, t1: VIEW.t1 + 5_000 } })
    await waitFor(() => expect(result.current.loading).toBe(false))
    expect(qc.getQueryCache().findAll({ queryKey: ['stream', 'density', id, STEP] }).length).toBeLessThanOrEqual(3)
    expect(spy.mock.calls.length - calls).toBeLessThanOrEqual(1)   // at most the newest chunk refetches
  })

  it('P3: a slow density for a new step keeps the previous step\'s lanes, unmixed, until every chunk answers', async () => {
    const busy = Array.from({ length: 2500 }, (_, i) => NOW - 3_000_000 + i * 1000)
    const d = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: busy, b: [NOW - 60_000] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: [], cursor: null, hasMore: false })
    const input: StreamDataInput = { query: Q, view: VIEW, live: false, widthPx: 1000, nowMs: NOW }
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(result.current.visibleTotal).toBe(2501))
    expect(result.current.stale).toBe(false)
    const releases: ((r: DensityResponse) => void)[] = []
    d.mockImplementation(() => new Promise<DensityResponse>(res => { releases.push(res) }))
    const zoomed = { t0: NOW - 1_800_000, t1: NOW }                       // zoom in: a finer step
    rerender({ ...input, view: zoomed })
    await waitFor(() => expect(releases.length).toBeGreaterThan(0))
    expect(result.current.step).toBeLessThan(STEP)
    // Still the old buckets, at their own step, counted over the new view: not blank.
    expect(result.current.stale).toBe(true)
    expect(result.current.bucketStep).toBe(STEP)
    expect(result.current.lanes.map(l => l.lane).sort()).toEqual(['a', 'b'])
    expect(result.current.lanes.find(l => l.lane === 'a')!.buckets.length).toBeGreaterThan(0)
    expect(result.current.visibleTotal).toBe(busy.filter(t => t + STEP * 1000 > zoomed.t0).length + 1)
    // One chunk of the new step answers: still the old data only (never a mix).
    const newStep = result.current.step
    await act(async () => { releases[0](density({ c: [NOW - 10_000] }, { stepSeconds: newStep })) })
    if (releases.length > 1) {
      expect(result.current.stale).toBe(true)
      expect(result.current.lanes.map(l => l.lane)).not.toContain('c')
    }
    await act(async () => { for (const r of releases.slice(1)) r(density({ c: [NOW - 10_000] }, { stepSeconds: newStep })) })
    await waitFor(() => expect(result.current.stale).toBe(false))
    expect(result.current.bucketStep).toBe(newStep)
    expect(result.current.lanes.map(l => l.lane)).toEqual(['c'])
  })

  it('P3: a new query does not show the previous query\'s density', async () => {
    const d = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [NOW - 60_000] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: [], cursor: null, hasMore: false })
    const input: StreamDataInput = { query: Q, view: VIEW, live: false, widthPx: 1000, nowMs: NOW }
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(result.current.lanes.map(l => l.lane)).toContain('a'))
    d.mockImplementation(() => new Promise<DensityResponse>(() => {}))
    rerender({ ...input, query: { ...Q, lanesBy: 'partition' }, view: { t0: NOW - 1_800_000, t1: NOW } })
    expect(result.current.stale).toBe(false)
    expect(result.current.lanes).toEqual([])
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

  it('a dim chip refetches the events in view, keeping the previous ones drawn meanwhile, but not density', async () => {
    const d = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [NOW - 60_000] }))
    const e = vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: [event('a', NOW - 60_000, 1)], cursor: null, hasMore: false })
    const input: StreamDataInput = { query: Q, view: VIEW, live: false, widthPx: 1000, nowMs: NOW }
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(result.current.eventsMode).toBe(true))
    const [dn, en] = [d.mock.calls.length, e.mock.calls.length]
    let release: (v: Awaited<ReturnType<typeof streamTimelineApi.events>>) => void = () => {}
    e.mockImplementation(() => new Promise(res => { release = res }))
    const dim: FilterChip = { mode: 'dim', key: 'messageType', value: 'Paid' }
    rerender({ ...input, query: { ...Q, hide: [dim] } })
    await waitFor(() => expect(e.mock.calls.length).toBeGreaterThan(en))
    expect(e.mock.calls.at(-1)![0].hide).toEqual([dim])
    expect(result.current.eventsMode).toBe(true)                    // no flash of density while the chunks reload
    expect(result.current.events.map(x => x.offset)).toEqual([1])
    await act(async () => release({ events: [{ ...event('a', NOW - 60_000, 1), dimmed: true }], cursor: null, hasMore: false }))
    await waitFor(() => expect(result.current.events[0].dimmed).toBe(true))
    expect(d.mock.calls.length).toBe(dn)
  })

  it('stamps live events with the dim chips of the follow connection that judged them', async () => {
    vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: [], cursor: null, hasMore: false })
    const dim: FilterChip = { mode: 'dim', key: 'header:region', value: 'eu' }
    const { result } = renderHook(() => useStreamData({ query: { ...Q, hide: [dim] }, view: VIEW, live: true, widthPx: 1000, nowMs: NOW }), { wrapper })
    await waitFor(() => expect(result.current.loading).toBe(false))
    const es = FakeEventSource.latest()
    expect(new URL(es.url).searchParams.getAll('dim')).toEqual(['header:region:eu'])
    act(() => es.open())
    act(() => es.emit('event', { ...event('a', NOW - 1000, 9), dimmed: true }))
    await waitFor(() => expect(result.current.events.some(x => x.offset === 9)).toBe(true))
    const live = result.current.events.find(x => x.offset === 9)!
    expect(serverDimmed(live, dimKeyOf([dim]))).toBe(true)
    expect(serverDimmed(live, dimKeyOf([{ ...dim, value: 'us' }]))).toBeUndefined()
  })

  it('after a live dim change, refetches the reconnect gap (density and events) only once the new connection opens', async () => {
    const d = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [NOW - 60_000] }))
    const e = vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: [event('a', NOW - 60_000, 1)], cursor: null, hasMore: false })
    const input: StreamDataInput = { query: Q, view: VIEW, live: true, widthPx: 1000, nowMs: NOW }
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(result.current.eventsMode).toBe(true))
    act(() => FakeEventSource.latest().open())
    await waitFor(() => expect(result.current.connected).toBe(true))
    const first = FakeEventSource.latest()
    const dn = d.mock.calls.length
    const dim: FilterChip = { mode: 'dim', key: 'messageType', value: 'Paid' }
    const withDim = () => e.mock.calls.filter(c => c[0].hide.length === 1).length
    rerender({ ...input, query: { ...Q, hide: [dim] } })
    await waitFor(() => expect(FakeEventSource.latest()).not.toBe(first))
    await waitFor(() => expect(withDim()).toBeGreaterThan(0))
    await waitFor(() => expect(result.current.loading).toBe(false))
    await new Promise(r => setTimeout(r, 50))
    expect(d.mock.calls.length).toBe(dn)                             // nothing before the new connection opens
    const beforeOpen = withDim()
    act(() => FakeEventSource.latest().open())
    await waitFor(() => expect(d.mock.calls.length).toBeGreaterThan(dn))
    await waitFor(() => expect(withDim()).toBeGreaterThan(beforeOpen))
    expect(d.mock.calls.at(-1)![0].hide).toEqual([dim])             // the gap reads the current query (density sends no dim)
  })

  it('pinning refetches density but not events', async () => {
    const d = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [NOW - 60_000] }))
    const e = vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: [event('a', NOW - 60_000, 1)], cursor: null, hasMore: false })
    const input: StreamDataInput = { query: Q, view: VIEW, live: false, widthPx: 1000, nowMs: NOW }
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(result.current.eventsMode).toBe(true))
    const [dn, en] = [d.mock.calls.length, e.mock.calls.length]
    rerender({ ...input, query: { ...Q, pinned: ['a'] } })
    await waitFor(() => expect(d.mock.calls.length).toBeGreaterThan(dn))
    expect(e.mock.calls.length).toBe(en)
  })

  it('refetches a chunk fetched before its end plus the settle margin, once', async () => {
    const start = chunkStartFor(NOW, STEP)
    const settled = start + W + 90_000
    const now = vi.spyOn(Date, 'now').mockReturnValue(NOW)
    const d = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [NOW - 1000] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: [], cursor: null, hasMore: false })
    const input: StreamDataInput = { query: Q, view: VIEW, live: true, widthPx: 1000, nowMs: NOW }
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(result.current.loading).toBe(false))
    const forChunk = () => d.mock.calls.filter(c => c[1] === start).length
    expect(forChunk()).toBe(1)
    now.mockReturnValue(settled + 1000)
    rerender({ ...input, nowMs: settled + 1000 })
    await waitFor(() => expect(forChunk()).toBe(2))
    rerender({ ...input, nowMs: settled + 20_000 })
    rerender({ ...input, nowMs: settled + 40_000 })
    await waitFor(() => expect(result.current.loading).toBe(false))
    expect(forChunk()).toBe(2)                                           // fetched after the margin: complete
  })

  it('de-duplicates pushed events by key and drops a gap refetch that finishes after unmount', async () => {
    let release: (r: DensityResponse) => void = () => {}
    const d = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: [], cursor: null, hasMore: false })
    const { result, unmount } = renderHook(() => useStreamData({ query: Q, view: VIEW, live: true, widthPx: 1000, nowMs: NOW }), { wrapper })
    await waitFor(() => expect(result.current.loading).toBe(false))
    const es = FakeEventSource.latest()
    act(() => es.open())
    const ev = event('b', Date.now() + 1, 9)
    act(() => { es.emit('event', ev); es.emit('event', ev) })
    await waitFor(() => expect(result.current.lanes.find(l => l.lane === 'b')?.buckets[0]?.count).toBe(1))

    d.mockImplementation(() => new Promise<DensityResponse>(res => { release = res }))
    act(() => es.emit('available', {}))
    await waitFor(() => expect(d.mock.calls.length).toBeGreaterThan(1))
    const key = densityChunkKey(streamQueryId(Q, true), STEP, chunkStartFor(NOW, STEP))
    const before = qc.getQueryData(key)
    unmount()
    await act(async () => { release(density({ zzz: [NOW] })) })
    expect(qc.getQueryData(key)).toBe(before)
  })
})

describe('useStreamData: boundaries, mode and races (fake timers)', () => {
  const mk = (now: number, extra: Partial<StreamDataInput> = {}): StreamDataInput =>
    ({ query: Q, view: { t0: now - 3_600_000, t1: now }, live: true, widthPx: 1000, nowMs: now, ...extra })
  const none = { events: [], cursor: null, hasMore: false }
  const sum = (r: { current: ReturnType<typeof useStreamData> }, lane: string) =>
    r.current.lanes.find(l => l.lane === lane)?.buckets.reduce((n, b) => n + b.count, 0) ?? 0

  beforeEach(() => { vi.useFakeTimers() })
  afterEach(() => { vi.useRealTimers() })

  it('still counts live events of the newest chunk after an older chunk settles', async () => {
    const c0 = chunkStartFor(NOW, STEP)
    const c1 = c0 + W
    vi.setSystemTime(NOW)
    const d = vi.spyOn(streamTimelineApi, 'density').mockImplementation(async () => density({ a: [] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue(none)
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: mk(NOW) })
    await vi.waitFor(() => expect(result.current.loading).toBe(false))
    act(() => FakeEventSource.latest().open())
    vi.setSystemTime(c1 + 1000)                                          // cross the chunk boundary
    rerender(mk(c1 + 1000))
    await vi.waitFor(() => expect(d.mock.calls.some(c => c[1] === c1)).toBe(true))
    await vi.waitFor(() => expect(result.current.loading).toBe(false))
    vi.setSystemTime(c1 + 2000)
    act(() => FakeEventSource.latest().emit('event', event('b', c1 + 2000, 1)))
    await vi.waitFor(() => expect(sum(result, 'b')).toBe(1))
    vi.setSystemTime(c1 + 91_000)                                        // c0 is now past end + settle margin
    rerender(mk(c1 + 91_000))
    await vi.waitFor(() => expect(d.mock.calls.filter(c => c[1] === c0)).toHaveLength(2))
    await vi.waitFor(() => expect(result.current.loading).toBe(false))
    expect(sum(result, 'b')).toBe(1)
  })

  it('stays in events mode across a chunk boundary between 80% and 100% of the limit', async () => {
    const c0 = W * 1000
    const c1 = c0 + W
    const now0 = c1 - 10_000
    vi.setSystemTime(now0)
    vi.spyOn(streamTimelineApi, 'density').mockImplementation(async (_q, from) => density({
      a: from === c0
        ? Array.from({ length: 1500 }, (_, i) => now0 - 3_000_000 + i * 1000)
        : from === c1 ? Array.from({ length: 200 }, (_, i) => c1 + i * 20) : [],
    }))
    const signals: AbortSignal[] = []
    vi.spyOn(streamTimelineApi, 'events').mockImplementation(async (_q, _f, _t, _o, signal) => {
      if (signal) signals.push(signal)
      return none
    })
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: mk(now0) })
    await vi.waitFor(() => expect(result.current.eventsMode).toBe(true))
    vi.setSystemTime(c1 + 5000)
    rerender(mk(c1 + 5000))
    await vi.waitFor(() => expect(result.current.visibleTotal).toBe(1700))
    await vi.waitFor(() => expect(result.current.loading).toBe(false))
    expect(result.current.eventsMode).toBe(true)
    expect(signals.length).toBeGreaterThan(1)
    expect(signals.every(sg => !sg.aborted)).toBe(true)
  })

  it('keeps the newest chunk density complete past the live buffer cap', async () => {
    vi.setSystemTime(NOW)
    vi.spyOn(streamTimelineApi, 'density').mockImplementation(async () => density({ a: [] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue(none)
    const { result } = renderHook(() => useStreamData(mk(NOW)), { wrapper })
    await vi.waitFor(() => expect(result.current.loading).toBe(false))
    const es = FakeEventSource.latest()
    act(() => es.open())
    const n = LIVE_BUFFER_MAX + 50
    act(() => { for (let i = 0; i < n; i++) es.emit('event', event('b', NOW + (i % 500), i)) })
    await vi.waitFor(() => expect(sum(result, 'b')).toBe(n))
  })

  it('lets the newer of a recovery refetch and a gap refetch win, whichever resolves last', async () => {
    vi.setSystemTime(NOW)
    const d = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [NOW - 1000] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue(none)
    const { result } = renderHook(() => useStreamData(mk(NOW)), { wrapper })
    await vi.waitFor(() => expect(result.current.loading).toBe(false))
    const key = densityChunkKey(streamQueryId(Q, true), STEP, chunkStartFor(NOW, STEP))
    const pending: Array<(r: DensityResponse) => void> = []
    d.mockImplementation(() => new Promise<DensityResponse>(res => { pending.push(res) }))
    act(() => { void qc.refetchQueries({ queryKey: key }) })             // the older fetch, via the query
    await vi.waitFor(() => expect(pending).toHaveLength(1))
    vi.setSystemTime(NOW + 5000)
    act(() => FakeEventSource.latest().emit('available', {}))             // the newer one, the gap refetch
    await vi.waitFor(() => expect(pending).toHaveLength(2))
    await act(async () => { pending[1](density({ x: [NOW] })) })
    await vi.waitFor(() => expect(qc.getQueryData<{ response: DensityResponse }>(key)?.response.lanes[0].lane).toBe('x'))
    await act(async () => { pending[0](density({ y: [NOW] })) })
    expect(qc.getQueryData<{ response: DensityResponse }>(key)?.response.lanes[0].lane).toBe('x')
  })

  it('does not mount events queries for a new step until density allows them', async () => {
    vi.setSystemTime(NOW)
    const d = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [NOW - 60_000] }))
    const e = vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ ...none, events: [event('a', NOW - 60_000, 1)] })
    const input = mk(NOW, { live: false })
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await vi.waitFor(() => expect(result.current.eventsMode).toBe(true))
    const before = e.mock.calls.length
    const releases: ((r: DensityResponse) => void)[] = []
    d.mockImplementation(() => new Promise<DensityResponse>(res => { releases.push(res) }))
    rerender({ ...input, view: { t0: NOW - 86_400_000, t1: NOW } })       // zoom out: a much wider step
    await act(async () => { await vi.advanceTimersByTimeAsync(200) })
    expect(result.current.step).toBeGreaterThan(STEP)
    expect(e.mock.calls.length).toBe(before)
    // The previous step's density stays drawn (P3) until every chunk of the new step answers.
    const wide = density({ a: Array.from({ length: 2500 }, (_, i) => NOW - 86_000_000 + i * 1000) })
    await act(async () => { releases.forEach((r, i) => r(i === releases.length - 1 ? wide : density({}))) })
    await vi.waitFor(() => expect(result.current.visibleTotal).toBe(2500))
    expect(result.current.eventsMode).toBe(false)
    expect(e.mock.calls.length).toBe(before)
  })

  it('refetches the newest density chunk once when the live buffer overflows, and the prune shrinks the counters', async () => {
    const c0 = chunkStartFor(NOW, STEP)
    vi.setSystemTime(NOW)
    const d = vi.spyOn(streamTimelineApi, 'density').mockImplementation(async () => density({ a: [] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue(none)
    const { result } = renderHook(() => useStreamData(mk(NOW)), { wrapper })
    await vi.waitFor(() => expect(result.current.loading).toBe(false))
    const es = FakeEventSource.latest()
    act(() => es.open())
    const loads = () => d.mock.calls.filter(c => c[1] === c0).length
    const before = loads()
    act(() => { for (let i = 0; i < LIVE_BUFFER_MAX; i++) es.emit('event', event('b', NOW + (i % 500), i)) })
    await act(async () => { await vi.advanceTimersByTimeAsync(50) })
    expect(loads()).toBe(before)                                          // not overflowed yet
    vi.setSystemTime(NOW + 1000)
    act(() => { for (let i = 0; i < 100; i++) es.emit('event', event('b', NOW + 600 + i, LIVE_BUFFER_MAX + i)) })
    await vi.waitFor(() => expect(loads()).toBe(before + 1))
    await vi.waitFor(() => expect(sum(result, 'b')).toBe(100))            // counters and buffer pruned to what the refetch lacks
    vi.setSystemTime(NOW + 2000)
    act(() => { for (let i = 0; i < 100; i++) es.emit('event', event('b', NOW + 800 + i, LIVE_BUFFER_MAX + 1000 + i)) })
    await act(async () => { await vi.advanceTimersByTimeAsync(100) })
    expect(loads()).toBe(before + 1)                                      // rate limited
  })

  it('runs a second gap trigger after a failed first run', async () => {
    vi.setSystemTime(NOW)
    const d = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [NOW - 1000] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue(none)
    const { result } = renderHook(() => useStreamData(mk(NOW)), { wrapper })
    await vi.waitFor(() => expect(result.current.loading).toBe(false))
    const es = FakeEventSource.latest()
    const rejects: Array<(e: Error) => void> = []
    const before = d.mock.calls.length
    d.mockImplementation(() => new Promise<DensityResponse>((_res, rej) => { rejects.push(rej) }))
    act(() => es.emit('available', {}))
    await vi.waitFor(() => expect(d.mock.calls.length).toBe(before + 1))
    act(() => es.emit('available', {}))                                   // second trigger while the first runs
    await act(async () => { await vi.advanceTimersByTimeAsync(50) })
    expect(d.mock.calls.length).toBe(before + 1)
    await act(async () => { rejects[0](new Error('boom')) })
    await vi.waitFor(() => expect(d.mock.calls.length).toBe(before + 2))
  })

  it('re-merges once per frame, not once per pushed event', async () => {
    vi.setSystemTime(NOW)
    vi.spyOn(streamTimelineApi, 'density').mockImplementation(async () => density({ a: [] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue(none)
    let renders = 0
    const { result } = renderHook(() => { renders += 1; return useStreamData(mk(NOW)) }, { wrapper })
    await vi.waitFor(() => expect(result.current.loading).toBe(false))
    const es = FakeEventSource.latest()
    act(() => es.open())
    const before = renders
    for (let i = 0; i < 100; i++) act(() => es.emit('event', event('b', NOW + i, i)))
    expect(renders - before).toBeLessThanOrEqual(1)
    await act(async () => { await vi.advanceTimersByTimeAsync(40) })
    expect(renders - before).toBeLessThanOrEqual(3)
    expect(sum(result, 'b')).toBe(100)
  })
})

describe('useStreamData: density keep', () => {
  const CS = chunkStartFor(NOW, STEP)                         // the newest chunk; the view straddles its start
  const A = CS - W, B = CS
  const TWO_CHUNKS = { t0: CS - 1_800_000, t1: CS + 1_800_000 }
  const L = 'L'
  const base = Array.from({ length: 59 }, (_, i) => `v${String(i).padStart(2, '0')}`)
  const withL = (at: number) => [...base.slice(0, at), L, ...base.slice(at)]
  /** Each chunk's one bucket: the last minute of an older chunk (inside the views below), the start of the newest. */
  const bucketT = (from: number) => (from < CS ? from + W - 60_000 : from)
  /** Lane counts per chunk start: index i of the order has 100 - i events. L is 48th in A and 53rd in B. */
  const orders = new Map<number, string[]>([[A, withL(47)], [B, withL(52)], [A - W, withL(10)]])

  /** /density as the server answers it: pinned, then kept lanes with events, then by count, 50 lanes. */
  function serve(q: StreamQueryParams, from: number, step: number, keep: readonly string[] = []): DensityResponse {
    const order = orders.get(from) ?? []
    const count = (lane: string) => 100 - order.indexOf(lane)
    const kept = new Set(keep)
    const ranked = [...order].sort((a, b) => Number(kept.has(b)) - Number(kept.has(a)) || count(b) - count(a) || a.localeCompare(b))
    const slots = 50 - q.pinned.length
    const lanes = ranked.slice(0, slots)
    const folded = ranked.slice(slots)
    const bucket = (n: number) => [{ t: bucketT(from), count: n, byColour: { '0': n } }]
    return {
      from: '', to: '', stepSeconds: step, lanesBy: 'topic', colourBy: 'partition',
      lanes: lanes.map(lane => ({ lane, pinned: false, total: count(lane), buckets: bucket(count(lane)) })),
      other: folded.length === 0 ? null
        : { total: folded.reduce((n, l) => n + count(l), 0), values: folded.length, buckets: bucket(folded.reduce((n, l) => n + count(l), 0)) },
    }
  }

  /** `serve` on another fixture. */
  function serveFrom(fixture: Map<number, string[]>, from: number, keep: readonly string[]): DensityResponse {
    const saved = orders.get(from)
    orders.set(from, fixture.get(from)!)
    try { return serve(Q, from, STEP, keep) } finally { if (saved) orders.set(from, saved) }
  }

  function mockServer(source: (from: number) => string[] | undefined = from => orders.get(from)) {
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: [], cursor: null, hasMore: false })
    return vi.spyOn(streamTimelineApi, 'density').mockImplementation(async (q, from, _to, step, _signal, keep) => {
      const saved = orders.get(from)
      const o = source(from)
      if (o) orders.set(from, o)
      try { return serve(q, from, step, keep) } finally { if (saved) orders.set(from, saved) }
    })
  }

  const keepOf = (call: unknown[]) => (call[5] as string[] | undefined) ?? []
  const startOf = (call: unknown[]) => call[1] as number
  /** Flushes effects and waits until nothing is fetching, three times: a request an effect would start has started. */
  const settle = async () => {
    for (let i = 0; i < 3; i++) {
      await act(async () => {})
      await waitFor(() => expect(qc.isFetching()).toBe(0))
    }
  }

  it('refetchesOnceWithKeepWhenAChunkFolds', async () => {
    const d = mockServer()
    const input: StreamDataInput = { query: Q, view: TWO_CHUNKS, live: false, widthPx: 1000, nowMs: NOW }
    const { result } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(d).toHaveBeenCalledTimes(4))
    await waitFor(() => expect(result.current.stale).toBe(false))
    await settle()
    expect(d).toHaveBeenCalledTimes(4)
    const [first, second, ...refetched] = d.mock.calls
    expect([keepOf(first), keepOf(second)]).toEqual([[], []])
    expect(refetched.map(startOf).sort()).toEqual([A, B])
    for (const c of refetched) {
      expect(keepOf(c)).toContain(L)
      expect(keepOf(c)).toHaveLength(50)
      expect(keepOf(c)).not.toContain('v49')
    }
    expect(keepOf(refetched[0])).toEqual(keepOf(refetched[1]))
  })

  it('laneHasNoGapAfterKeep', async () => {
    mockServer()
    const input: StreamDataInput = { query: Q, view: TWO_CHUNKS, live: false, widthPx: 1000, nowMs: NOW }
    const { result } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(result.current.lanes.find(l => l.lane === L)?.buckets.length).toBe(2))
    const lane = result.current.lanes.find(l => l.lane === L)!
    expect(lane.buckets.map(b => [b.t, b.count])).toEqual([[bucketT(A), 53], [B, 48]])
    expect(result.current.lanes).toHaveLength(50)
    expect(result.current.lanes.map(l => l.lane)).not.toContain('v49')
  })

  it('keeps showing the first pass while the keep refetch loads', async () => {
    const d = mockServer()
    const input: StreamDataInput = { query: Q, view: TWO_CHUNKS, live: false, widthPx: 1000, nowMs: NOW }
    const releases: (() => void)[] = []
    const real = d.getMockImplementation()!
    d.mockImplementation(async (...args) => {
      if (keepOf(args).length > 0) await new Promise<void>(r => { releases.push(r) })
      return real(...args)
    })
    const { result } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(releases.length).toBe(2))
    // the first pass, not blank, already cut to the keep set (the union's 51st lane is in `other`)
    expect(result.current.lanes).toHaveLength(50)
    expect(result.current.lanes.find(l => l.lane === L)!.buckets).toHaveLength(1)
    expect(result.current.other).not.toBeNull()
    expect(result.current.stale).toBe(true)
    await act(async () => { releases.forEach(r => r()) })
    await waitFor(() => expect(result.current.stale).toBe(false))
    expect(result.current.lanes).toHaveLength(50)
  })

  it('noKeepWithoutOther', async () => {
    const few = (from: number) => orders.get(from)?.slice(0, 10)
    const d = mockServer(few)
    const input: StreamDataInput = { query: Q, view: TWO_CHUNKS, live: false, widthPx: 1000, nowMs: NOW }
    const { result } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(result.current.loading).toBe(false))
    await settle()
    expect(d).toHaveBeenCalledTimes(2)
    expect(d.mock.calls.map(keepOf)).toEqual([[], []])
    expect(qc.getQueryData(densityChunkKey(streamQueryId(Q, true), STEP, A))).toBeDefined()
  })

  it('panUsesTheSameKeep', async () => {
    const d = mockServer()
    const input: StreamDataInput = { query: Q, view: TWO_CHUNKS, live: false, widthPx: 1000, nowMs: NOW }
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(d).toHaveBeenCalledTimes(4))
    await waitFor(() => expect(result.current.stale).toBe(false))
    const keep = keepOf(d.mock.calls[3])
    rerender({ ...input, view: { t0: A - 1_800_000, t1: A + 1_800_000 } })   // loads A - W, A is cached
    await waitFor(() => expect(d).toHaveBeenCalledTimes(5))
    await settle()
    expect(d).toHaveBeenCalledTimes(5)
    expect(startOf(d.mock.calls[4])).toBe(A - W)
    expect(keepOf(d.mock.calls[4])).toEqual(keep)
  })

  it('stepChangeResetsKeep', async () => {
    const d = mockServer()
    const input: StreamDataInput = { query: Q, view: TWO_CHUNKS, live: false, widthPx: 1000, nowMs: NOW }
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(d).toHaveBeenCalledTimes(4))
    await waitFor(() => expect(result.current.stale).toBe(false))
    rerender({ ...input, widthPx: 500 })                                       // a coarser step
    await waitFor(() => expect(result.current.step).not.toBe(STEP))
    await waitFor(() => expect(d.mock.calls.length).toBeGreaterThan(4))
    const newStep = result.current.step
    const atNewStep = d.mock.calls.slice(4).filter(c => c[3] === newStep)
    expect(atNewStep.length).toBeGreaterThan(0)
    expect(keepOf(atNewStep[0])).toEqual([])
    await settle()                                   // the new step's own keep refetch must not leak into the next test
  })

  /** A: v48 and v49 have no events (fillers take their slots after keep); B: L is 53rd. */
  const gappy = new Map<number, string[]>([[A, withL(47).filter(l => l !== 'v48' && l !== 'v49')], [B, withL(52)]])
  const page = (hidden: string[], previousAuto: string[] = []) => (totals: LaneTotal[]) =>
    shownLanes(totals, { pinned: [], hidden, order: [] }, previousAuto)

  it('hiddenLaneLeavesNoGapAndTheFillerGoesToOther', async () => {
    const d = mockServer(from => gappy.get(from))
    const input: StreamDataInput = { query: Q, view: TWO_CHUNKS, live: false, widthPx: 1000, nowMs: NOW,
      shownLanes: page(['v00']), hiddenLanes: ['v00'] }
    const { result } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(d).toHaveBeenCalledTimes(4))
    await waitFor(() => expect(result.current.stale).toBe(false))
    await settle()
    expect(d).toHaveBeenCalledTimes(4)
    const keep = keepOf(d.mock.calls[3])
    expect(keep).not.toContain('v00')                       // hidden: not shown, so not kept
    expect(keep).toContain(L)
    expect(keep).toHaveLength(50)
    const lanes = result.current.lanes.map(l => l.lane)
    expect(lanes).not.toContain('v50')                      // the filler of A, folded by the server in B
    for (const k of keep) expect(lanes).toContain(k)
    expect(result.current.lanes.find(l => l.lane === L)!.buckets.map(b => [b.t, b.count])).toEqual([[bucketT(A), 53], [B, 48]])
    const otherAt = new Map(result.current.other!.buckets.map(b => [b.t, b.count]))
    const served = serveFrom(gappy, A, keep)
    expect(served.lanes.map(l => l.lane)).toContain('v50')  // the fake server did fill the slot with v50
    expect(otherAt.get(bucketT(A))).toBe(served.other!.total + served.lanes.filter(l => !keep.includes(l.lane) && l.lane !== 'v00')
      .reduce((n, l) => n + l.total, 0))
    // what the page shows: the kept lanes, and v50 only in `other`
    expect(shownLanes(result.current.lanes, { pinned: [], hidden: ['v00'], order: [] }, []).sort()).toEqual([...keep].sort())
  })

  it('aFillerOutsideTheKeepSetGoesToOtherWhateverTheAutoOrder', async () => {
    const d = mockServer(from => gappy.get(from))
    const input: StreamDataInput = { query: Q, view: TWO_CHUNKS, live: false, widthPx: 1000, nowMs: NOW, shownLanes: page([]) }
    const { result } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(d).toHaveBeenCalledTimes(4))
    await waitFor(() => expect(result.current.stale).toBe(false))
    await settle()
    expect(d).toHaveBeenCalledTimes(4)
    const keep = keepOf(d.mock.calls[3])
    expect(keep).not.toContain('v50')
    expect(serveFrom(gappy, A, keep).lanes.map(l => l.lane)).toContain('v50')
    expect(result.current.lanes.map(l => l.lane)).not.toContain('v50')
    // P6: an auto order that ranks v50 first (from an earlier window) cannot show it: it is not a lane
    expect(shownLanes(result.current.lanes, { pinned: [], hidden: [], order: [] }, ['v50'])).not.toContain('v50')
    expect(result.current.lanes.map(l => l.lane).sort()).toEqual([...keep].sort())
  })

  it('unhideRecomputesTheKeepSetOnceAndShowsTheLaneWithNoGap', async () => {
    const d = mockServer()
    const input: StreamDataInput = { query: Q, view: TWO_CHUNKS, live: false, widthPx: 1000, nowMs: NOW,
      shownLanes: page(['v00']), hiddenLanes: ['v00'] }
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(d).toHaveBeenCalledTimes(4))
    await settle()
    expect(keepOf(d.mock.calls[3])).not.toContain('v00')
    rerender({ ...input, shownLanes: page([]), hiddenLanes: [] })            // unhide v00
    await waitFor(() => expect(d).toHaveBeenCalledTimes(6))
    await settle()
    expect(d).toHaveBeenCalledTimes(6)                                       // one round, no loop
    for (const c of d.mock.calls.slice(4)) expect(keepOf(c)).toContain('v00')
    expect(d.mock.calls.slice(4).map(startOf).sort()).toEqual([A, B])
    const v00 = result.current.lanes.find(l => l.lane === 'v00')!
    expect(v00.buckets.map(b => [b.t, b.count])).toEqual([[bucketT(A), 100], [B, 100]])
    expect(shownLanes(result.current.lanes, { pinned: [], hidden: [], order: [] }, [])).toContain('v00')
  })

  it('hideRecomputesTheKeepSetOnceAndStillShows50Lanes', async () => {
    const d = mockServer()
    const input: StreamDataInput = { query: Q, view: TWO_CHUNKS, live: false, widthPx: 1000, nowMs: NOW,
      shownLanes: page([]), hiddenLanes: [] }
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(d).toHaveBeenCalledTimes(4))
    await settle()
    expect(keepOf(d.mock.calls[3])).not.toContain('v49')
    rerender({ ...input, shownLanes: page(['v48']), hiddenLanes: ['v48'] })  // hide v48
    await waitFor(() => expect(d).toHaveBeenCalledTimes(6))
    await settle()
    expect(d).toHaveBeenCalledTimes(6)
    for (const c of d.mock.calls.slice(4)) {
      expect(keepOf(c)).toContain('v49')
      expect(keepOf(c)).not.toContain('v48')
    }
    const shown = shownLanes(result.current.lanes, { pinned: [], hidden: ['v48'], order: [] }, [])
    expect(shown).toHaveLength(50)
    expect(result.current.lanes.find(l => l.lane === 'v49')!.buckets).toHaveLength(2)
  })

  it('aHideAfterAPanStartsAgainFromAFirstPassWhenOneIsMissingAndSettles', async () => {
    const d = mockServer()
    const input: StreamDataInput = { query: Q, view: TWO_CHUNKS, live: false, widthPx: 1000, nowMs: NOW,
      shownLanes: page([]), hiddenLanes: [] }
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(d).toHaveBeenCalledTimes(4))
    const panned = { ...input, view: { t0: A - 1_800_000, t1: A + 1_800_000 } }
    rerender(panned)                                                       // A - W is loaded with keep only
    await waitFor(() => expect(d).toHaveBeenCalledTimes(5))
    await settle()
    rerender({ ...panned, shownLanes: page(['v00']), hiddenLanes: ['v00'] })
    await settle()
    const after = d.mock.calls.slice(5)
    // A - W's first pass (A's is cached), then both chunks once with the new keep
    expect(after.map(c => [startOf(c), keepOf(c).length > 0]).sort((x, y) => Number(x[0]) - Number(y[0]) || Number(x[1]) - Number(y[1])))
      .toEqual([[A - W, false], [A - W, true], [A, true]])
    expect(keepOf(after[1])).toEqual(keepOf(after[2]))
    for (const c of after.filter(c => keepOf(c).length > 0)) expect(keepOf(c)).not.toContain('v00')
    expect(result.current.stale).toBe(false)
  })
})
