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
    const id = streamQueryId(Q, true)   // density keys include the pinned lanes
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
