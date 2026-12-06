// @vitest-environment jsdom
import { describe, it, expect, vi, afterEach } from 'vitest'
import { renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import type { ResolvedWindow } from '../stores/timeWindow'
import { telemetryApi, type TraceView } from '../api/telemetry'
import { useTrace, useTraceList } from './useTraces'

function wrapper(qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })) {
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

  const DAY = 86_400_000

  it('clamps a past window longer than 7 days to its last 7 days', async () => {
    const spy = vi.spyOn(telemetryApi, 'traces').mockResolvedValue([])
    const to = 100 * DAY

    renderHook(() => useTraceList({ live: false, from: to - 30 * DAY, to, spanMs: 30 * DAY }), { wrapper: wrapper() })

    await waitFor(() => expect(spy).toHaveBeenCalledWith(to - 7 * DAY, to, undefined))
  })

  it('clamps a live window longer than 7 days to the last 7 days', async () => {
    vi.spyOn(Date, 'now').mockReturnValue(100 * DAY)
    const spy = vi.spyOn(telemetryApi, 'traces').mockResolvedValue([])

    renderHook(() => useTraceList({ live: true, from: 0, to: 0, spanMs: 30 * DAY }), { wrapper: wrapper() })

    await waitFor(() => expect(spy).toHaveBeenCalledWith(93 * DAY, 100 * DAY, undefined))
  })

  it('keeps one query across re-renders while live, although from/to move', async () => {
    const spy = vi.spyOn(telemetryApi, 'traces').mockResolvedValue([])
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const live = (now: number): ResolvedWindow => ({ live: true, from: now - 60_000, to: now, spanMs: 60_000 })

    const { rerender } = renderHook(({ now }) => useTraceList(live(now)), { wrapper: wrapper(qc), initialProps: { now: 1_000_000 } })
    await waitFor(() => expect(spy).toHaveBeenCalledTimes(1))
    rerender({ now: 1_005_000 })
    rerender({ now: 1_010_000 })

    expect(qc.getQueryCache().findAll({ queryKey: ['telemetry', 'traces'] })).toHaveLength(1)
    expect(qc.getQueryCache().getAll()[0].queryKey).toEqual(['telemetry', 'traces', 'live', 60_000, ''])
    expect(spy).toHaveBeenCalledTimes(1)
  })
})
