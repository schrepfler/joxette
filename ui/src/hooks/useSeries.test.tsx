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
