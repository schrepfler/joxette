// @vitest-environment jsdom
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'
import { act, renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { telemetryApi, TelemetryUnavailableError, type MetricSeries, type SeriesBucket, type SeriesSpec } from '../api/telemetry'
import type { ChunkData } from './useSeriesChunks'
import { seriesChunkKey } from '../lib/telemetryStep'
import { useSeriesChunks } from './useSeriesChunks'
import { useLiveSeries } from './useLiveSeries'
import { MetricsStreamProvider } from './useMetricsStream'
import { TelemetryRecovery } from '../components/TelemetryRecovery'
import { markTelemetryAvailable, markTelemetryUnavailable } from '../stores/telemetryStatus'
import { FakeEventSource } from '../test/fakeEventSource'

const SPEC: SeriesSpec = { name: 'joxette.messages.written', tags: { topic: 'orders' } }
const LAG: SeriesSpec = { name: 'joxette.consumer.lag', tags: {} }
const WRITTEN_KEY = 'joxette.messages.written|topic=orders|10'

function deferred<T>() {
  let resolve!: (v: T) => void
  const promise = new Promise<T>(r => { resolve = r })
  return { promise, resolve }
}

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
function liveWrapper(live = true, qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })) {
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

describe('useSeriesChunks truncated live chunk', () => {
  it('refetches a chunk fetched while it was the newest once now moves past it', async () => {
    const now = vi.spyOn(Date, 'now').mockReturnValue(997_003_000)   // chunk 995000..1000000 at step 10
    const spy = vi.spyOn(telemetryApi, 'series').mockResolvedValue(seriesOf([]))
    const { rerender } = renderHook(({ nowSec }) => useSeriesChunks(SPEC, 10, [995_000], nowSec),
      { wrapper: wrapper(), initialProps: { nowSec: 997_003 } })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(1))
    expect(spy.mock.calls[0][2]).toBe(997_010_000)   // truncated at the bucket after now

    now.mockReturnValue(1_001_000_000)
    rerender({ nowSec: 1_001_000 })

    await waitFor(() => expect(spy).toHaveBeenCalledTimes(2))
    expect(spy.mock.calls[1][2]).toBe(1_000_000_000)   // now the whole chunk
    rerender({ nowSec: 1_001_010 })
    await flush()
    expect(spy).toHaveBeenCalledTimes(2)   // complete now: no more refetches
  })
})

describe('useSeriesChunks settle time and retry', () => {
  const settle = 90   // max(2 * 10, 90)

  it('treats a chunk fetched just after its end as incomplete until the settle time has passed', async () => {
    const now = vi.spyOn(Date, 'now').mockReturnValue(1_000_010_000)   // 10 s after the chunk end
    const spy = vi.spyOn(telemetryApi, 'series').mockResolvedValue(seriesOf([]))
    const { rerender } = renderHook(({ nowSec }) => useSeriesChunks(SPEC, 10, [995_000], nowSec),
      { wrapper: wrapper(), initialProps: { nowSec: 1_000_010 } })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(1))

    rerender({ nowSec: 1_000_000 + settle - 1 })   // still inside the settle window
    await flush()
    expect(spy).toHaveBeenCalledTimes(1)

    now.mockReturnValue((1_000_000 + settle + 5) * 1000)
    rerender({ nowSec: 1_000_000 + settle + 5 })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(2))
    rerender({ nowSec: 1_000_000 + settle + 15 })
    await flush()
    expect(spy).toHaveBeenCalledTimes(2)   // fetched after the settle time: complete
  })

  it('retries a failed truncation refetch once now has moved on by a step', async () => {
    const now = vi.spyOn(Date, 'now').mockReturnValue(997_003_000)
    const spy = vi.spyOn(telemetryApi, 'series').mockResolvedValueOnce(seriesOf([]))
      .mockRejectedValueOnce(new Error('boom')).mockResolvedValue(seriesOf([]))
    const { result, rerender } = renderHook(({ nowSec }) => useSeriesChunks(SPEC, 10, [995_000], nowSec),
      { wrapper: wrapper(), initialProps: { nowSec: 997_003 } })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(1))

    now.mockReturnValue(1_001_000_000)
    rerender({ nowSec: 1_001_000 })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(2))   // fails
    await waitFor(() => expect(result.current.error).not.toBeNull())   // the error state has rendered
    await flush()
    expect(spy).toHaveBeenCalledTimes(2)                        // not retried in a hot loop

    rerender({ nowSec: 1_001_010 })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(3))   // a step later: retried and succeeds
    rerender({ nowSec: 1_001_020 })
    await flush()
    expect(spy).toHaveBeenCalledTimes(3)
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
    expect(onWritten).toHaveBeenCalledWith([bucket(1_000, 4.2)], { historical: false })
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

    // null buckets pass through so the chart draws a gap; the batch is flagged historical
    await waitFor(() => expect(onBuckets).toHaveBeenLastCalledWith(
      [bucket(1_000, 4.2), bucket(1_010, null), bucket(1_020, 7)], { historical: true }))
    expect(spy.mock.calls[0].slice(1)).toEqual([1_000_000, 1_040_000, 10])
  })
  it('drops a refetch response that a step change made stale', async () => {
    vi.spyOn(Date, 'now').mockReturnValue(1_030_000)
    const slow = deferred<MetricSeries>()
    const fresh = deferred<MetricSeries>()
    const spy = vi.spyOn(telemetryApi, 'series')
      .mockImplementationOnce(() => slow.promise)
      .mockImplementation(() => fresh.promise)
    const onBuckets = vi.fn()
    const { rerender } = renderHook(({ step }) => useLiveSeries(SPEC, step, true, onBuckets),
      { wrapper: liveWrapper(), initialProps: { step: 10 } })
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    const es = FakeEventSource.latest()
    act(() => es.open())
    act(() => { es.fail(); es.open() })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(1))

    rerender({ step: 30 })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(2))
    await act(async () => { slow.resolve(seriesOf([bucket(1_000, 1)])) })
    expect(onBuckets).not.toHaveBeenCalled()

    await act(async () => { fresh.resolve(seriesOf([bucket(1_020, 2)], 30)) })
    expect(onBuckets).toHaveBeenCalledTimes(1)
    expect(onBuckets).toHaveBeenCalledWith([bucket(1_020, 2)], { historical: true })
  })

  it('delivers once when two triggers refetch the same gap', async () => {
    vi.spyOn(Date, 'now').mockReturnValue(1_030_000)
    const spy = vi.spyOn(telemetryApi, 'series').mockResolvedValue(seriesOf([bucket(1_020, 7)]))
    const onBuckets = vi.fn()
    renderHook(() => useLiveSeries(SPEC, 10, true, onBuckets), { wrapper: liveWrapper() })
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    const es = FakeEventSource.latest()
    act(() => es.open())

    await act(async () => { es.fail(); es.open(); es.emit('available', {}) })

    await waitFor(() => expect(onBuckets).toHaveBeenCalledTimes(1))
    await flush()
    expect(spy).toHaveBeenCalledTimes(2)
    expect(onBuckets).toHaveBeenCalledTimes(1)
  })

  it('after an outage with no pushes, refetches from the end of the loaded data, split at 2000 points', async () => {
    vi.spyOn(Date, 'now').mockReturnValue(30_000_000)   // now = 30000 s
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const loaded: ChunkData = { series: seriesOf([]), fetchedAtSec: 500 }   // covers chunk 0 up to 510
    qc.setQueryData(seriesChunkKey(SPEC, 10, 0), loaded)
    const spy = vi.spyOn(telemetryApi, 'series').mockResolvedValue(seriesOf([]))
    renderHook(() => useLiveSeries(SPEC, 10, true, vi.fn()), { wrapper: liveWrapper(true, qc) })
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    const es = FakeEventSource.latest()
    act(() => es.open())

    act(() => es.emit('available', {}))

    await waitFor(() => expect(spy).toHaveBeenCalled())
    expect(spy.mock.calls.map(c => [c[1], c[2]])).toEqual([[20_500_000, 30_010_000], [500_000, 20_500_000]])   // newest first, sequential
  })

  it('reports keys beyond the 32-series cap as not connected', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const specs = Array.from({ length: 33 }, (_, i): SeriesSpec => ({ name: `m.${String(i).padStart(2, '0')}`, tags: {} }))
    const { result } = renderHook(() => specs.map(sp => useLiveSeries(sp, 10, true, vi.fn()).connected),
      { wrapper: liveWrapper() })
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    expect(new URL(FakeEventSource.latest().url).searchParams.getAll('series')).toHaveLength(32)
    act(() => FakeEventSource.latest().open())
    expect(result.current.filter(Boolean)).toHaveLength(32)
    expect(result.current[32]).toBe(false)
    expect(warn).toHaveBeenCalledTimes(1)
  })
  it('does not let a refetch overwrite a bucket pushed while it was in flight', async () => {
    vi.spyOn(Date, 'now').mockReturnValue(1_030_000)
    const pending = deferred<MetricSeries>()
    vi.spyOn(telemetryApi, 'series').mockImplementation(() => pending.promise)
    const onBuckets = vi.fn()
    renderHook(() => useLiveSeries(SPEC, 10, true, onBuckets), { wrapper: liveWrapper() })
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    const es = FakeEventSource.latest()
    act(() => es.open())
    act(() => { es.fail(); es.open() })           // refetch starts

    act(() => es.emit('bucket', { series: WRITTEN_KEY, ...bucket(1_020, 9) }))
    await act(async () => { pending.resolve(seriesOf([bucket(1_010, 1), bucket(1_020, 7)])) })

    expect(onBuckets).toHaveBeenLastCalledWith([bucket(1_010, 1)], { historical: true })
  })
  it('delivers the newer windows when an older window of the refetch fails', async () => {
    vi.spyOn(Date, 'now').mockReturnValue(30_000_000)   // gap from 500 s: two windows
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    qc.setQueryData(seriesChunkKey(SPEC, 10, 0), { series: seriesOf([]), fetchedAtSec: 500 } satisfies ChunkData)
    const spy = vi.spyOn(telemetryApi, 'series')
      .mockResolvedValueOnce(seriesOf([bucket(29_990, 5)]))      // newest window
      .mockRejectedValueOnce(new Error('timeout'))               // older window
    const onBuckets = vi.fn()
    renderHook(() => useLiveSeries(SPEC, 10, true, onBuckets), { wrapper: liveWrapper(true, qc) })
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    const es = FakeEventSource.latest()
    act(() => es.open())

    act(() => es.emit('available', {}))

    await waitFor(() => expect(onBuckets).toHaveBeenCalledTimes(1))
    expect(spy).toHaveBeenCalledTimes(2)
    expect(onBuckets).toHaveBeenCalledWith([bucket(29_990, 5)], { historical: true })
  })
})

describe('telemetry recovery', () => {
  it('refetches a chunk that failed during an outage once telemetry is available again', async () => {
    markTelemetryAvailable()
    const spy = vi.spyOn(telemetryApi, 'series')
      .mockRejectedValueOnce(new TelemetryUnavailableError('down'))
      .mockResolvedValue(seriesOf([bucket(1000, 7)]))
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const w = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={qc}><TelemetryRecovery />{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => useSeriesChunks(SPEC, 10, [0], 1_000_000), { wrapper: w })
    await waitFor(() => expect(result.current.error).toBeInstanceOf(TelemetryUnavailableError))
    act(() => { markTelemetryUnavailable('down') })
    expect(spy).toHaveBeenCalledTimes(1)

    act(() => { markTelemetryAvailable() })

    await waitFor(() => expect(spy).toHaveBeenCalledTimes(2))
    await waitFor(() => expect(result.current.buckets.map(b => b.value)).toEqual([7]))
    expect(result.current.error).toBeNull()
  })
})
