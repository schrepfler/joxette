// @vitest-environment jsdom
import { describe, it, expect, vi, afterEach, beforeEach } from 'vitest'
import { renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { telemetryApi, type TraceSummary } from '../api/telemetry'
import { filterToWindow, traceIdsByRunId, useWindowedHistory } from './useWindowedHistory'
import { setWindow, goLive, timeWindowStore } from '../stores/timeWindow'

const T = (iso: string) => Date.parse(iso)
const rows = [
  { id: 1, startedAt: '2026-12-05T09:59:00Z' },
  { id: 2, startedAt: '2026-12-05T10:30:00Z' },
  { id: 3, startedAt: '2026-12-05T11:00:01Z' },
]
const summary = (traceId: string, runId: number | null): TraceSummary =>
  ({ traceId, name: 'joxette.compaction', instanceId: 'h:1', status: 'OK', startTime: '', durationNanos: 1, runId })

let qcOf: QueryClient
function wrapper() {
  const qc = qcOf = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return ({ children }: { children: ReactNode }) => <QueryClientProvider client={qc}>{children}</QueryClientProvider>
}

beforeEach(() => goLive())
afterEach(() => { vi.restoreAllMocks() })

describe('windowed history', () => {
  it('keeps rows that started inside the window', () => {
    expect(filterToWindow(rows, T('2026-12-05T10:00:00Z'), T('2026-12-05T11:00:00Z')).map(r => r.id)).toEqual([2])
  })

  it('maps run ids to trace ids, skipping spans without one', () => {
    expect(traceIdsByRunId([summary('a', 7), summary('b', null)])).toEqual(new Map([[7, 'a']]))
  })

  it('filters to the shared window and links rows through joxette.run.id', async () => {
    setWindow(T('2026-12-05T10:00:00Z'), T('2026-12-05T11:00:00Z'))
    const spy = vi.spyOn(telemetryApi, 'traces').mockResolvedValue([summary('trace-2', 2)])

    const { result } = renderHook(() => useWindowedHistory(rows, 'joxette.compaction'), { wrapper: wrapper() })

    expect(result.current.rows.map(r => r.id)).toEqual([2])
    await waitFor(() => expect(result.current.traceIdFor(2)).toBe('trace-2'))
    expect(result.current.traceIdFor(1)).toBeNull()
    expect(spy).toHaveBeenCalledWith(T('2026-12-05T10:00:00Z'), T('2026-12-05T11:00:00Z'), 'joxette.compaction', 1000)
  })

  it('reports rows older than the last 7 days of the window as beyond trace lookup', () => {
    setWindow(T('2026-11-01T00:00:00Z'), T('2026-12-05T00:00:00Z'))
    vi.spyOn(telemetryApi, 'traces').mockResolvedValue([])
    const old = [{ id: 1, startedAt: '2026-11-02T00:00:00Z' }, { id: 2, startedAt: '2026-12-04T00:00:00Z' }]
    const { result } = renderHook(() => useWindowedHistory(old, 'joxette.compaction'), { wrapper: wrapper() })
    expect(result.current.beyondLookup('2026-11-02T00:00:00Z')).toBe(true)
    expect(result.current.beyondLookup('2026-12-04T00:00:00Z')).toBe(false)
  })

  it('still returns rows when the trace lookup fails', async () => {
    setWindow(T('2026-12-05T10:00:00Z'), T('2026-12-05T11:00:00Z'))
    vi.spyOn(telemetryApi, 'traces').mockRejectedValue(new Error('503'))
    const { result } = renderHook(() => useWindowedHistory(rows, 'joxette.compaction'), { wrapper: wrapper() })
    await waitFor(() => expect(telemetryApi.traces).toHaveBeenCalled())
    await waitFor(() => expect(qcOf.getQueryState(['telemetry', 'traces', T('2026-12-05T10:00:00Z'), T('2026-12-05T11:00:00Z'), 'joxette.compaction', 1000])?.status).toBe('error'))
    expect(result.current.rows.map(r => r.id)).toEqual([2])
    expect(result.current.traceIdFor(2)).toBeNull()
  })

  it('explains a missing link when the trace list was truncated', async () => {
    setWindow(T('2026-12-05T10:00:00Z'), T('2026-12-05T11:00:00Z'))
    const full = Array.from({ length: 1000 }, (_, k) => summary(`t${k}`, 1000 + k))
    vi.spyOn(telemetryApi, 'traces').mockResolvedValue(full)
    const { result } = renderHook(() => useWindowedHistory(rows, 'joxette.compaction'), { wrapper: wrapper() })
    await waitFor(() => expect(result.current.truncated).toBe(true))
    expect(result.current.missingTraceTitle('2026-12-05T10:30:00Z')).toBe('Trace list truncated at 1000 runs in this window')
  })
})

describe('earlier runs hint', () => {
  it('offers the last 7 days when the window is empty but earlier runs exist', () => {
    const now = Date.parse('2026-12-05T12:00:00Z')
    vi.spyOn(Date, 'now').mockReturnValue(now)
    vi.spyOn(telemetryApi, 'traces').mockResolvedValue([])
    setWindow(now - 3_600_000, now)
    const old = [{ id: 1, startedAt: '2026-12-05T03:00:00Z' }, { id: 2, startedAt: '2026-12-04T03:00:00Z' }]

    const { result } = renderHook(() => useWindowedHistory(old, 'joxette.compaction'), { wrapper: wrapper() })

    expect(result.current.rows).toEqual([])
    expect(result.current.earlier?.count).toBe(2)
    result.current.earlier!.showLast7d()
    expect(timeWindowStore.state).toMatchObject({ live: false, from: now - 7 * 86_400_000, to: now })
  })

  it('keeps a live window live when widening to 7 days', () => {
    vi.spyOn(telemetryApi, 'traces').mockResolvedValue([])
    goLive(3_600_000)
    const old = [{ id: 1, startedAt: new Date(Date.now() - 3 * 3_600_000).toISOString() }]
    const { result } = renderHook(() => useWindowedHistory(old, 'joxette.compaction'), { wrapper: wrapper() })
    expect(result.current.earlier?.count).toBe(1)

    result.current.earlier!.showLast7d()

    expect(timeWindowStore.state).toMatchObject({ live: true, spanMs: 7 * 86_400_000 })
  })

  it('has no hint when the window has rows or there are no earlier runs', () => {
    vi.spyOn(telemetryApi, 'traces').mockResolvedValue([])
    setWindow(T('2026-12-05T10:00:00Z'), T('2026-12-05T11:00:00Z'))
    const a = renderHook(() => useWindowedHistory(rows, 'x'), { wrapper: wrapper() })
    expect(a.result.current.earlier).toBeNull()
    const b = renderHook(() => useWindowedHistory([], 'x'), { wrapper: wrapper() })
    expect(b.result.current.earlier).toBeNull()
  })
})
