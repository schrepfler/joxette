// @vitest-environment jsdom
import { describe, it, expect, vi, afterEach, beforeEach } from 'vitest'
import { renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { telemetryApi, type TraceSummary } from '../api/telemetry'
import { filterToWindow, traceIdsByRunId, useWindowedHistory } from './useWindowedHistory'
import { setWindow, goLive } from '../stores/timeWindow'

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
