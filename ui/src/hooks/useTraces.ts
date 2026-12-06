import { useQuery } from '@tanstack/react-query'
import { telemetryApi } from '../api/telemetry'
import type { ResolvedWindow } from '../stores/timeWindow'

/** The server rejects trace-list windows longer than this with a 400. */
export const MAX_TRACE_WINDOW_MS = 7 * 24 * 60 * 60 * 1000

export function useTrace(traceId: string) {
  return useQuery({
    queryKey: ['telemetry', 'trace', traceId],
    queryFn: () => telemetryApi.trace(traceId),
    staleTime: 60_000,
    retry: false,
  })
}

/** True when the window is longer than the server accepts, so the list shows only its last 7 days. */
export function isTraceWindowClamped(win: ResolvedWindow): boolean {
  return (win.live ? win.spanMs : win.to - win.from) > MAX_TRACE_WINDOW_MS
}

/**
 * Root spans in the shared window, clamped to its last 7 days; a live window is re-read every 15 s.
 * A live window's from/to change on every render, so its key holds only the span and now is read in the queryFn.
 */
export function useTraceList(win: ResolvedWindow, name?: string, limit?: number) {
  return useQuery({
    queryKey: win.live
      ? ['telemetry', 'traces', 'live', win.spanMs, name ?? '', ...(limit === undefined ? [] : [limit])]
      : ['telemetry', 'traces', win.from, win.to, name ?? '', ...(limit === undefined ? [] : [limit])],
    queryFn: () => {
      const to = win.live ? Date.now() : win.to
      const from = win.live ? to - win.spanMs : win.from
      const f = Math.max(from, to - MAX_TRACE_WINDOW_MS)
      return limit === undefined ? telemetryApi.traces(f, to, name) : telemetryApi.traces(f, to, name, limit)
    },
    refetchInterval: win.live ? 15_000 : false,
    staleTime: win.live ? 10_000 : Infinity,
    retry: false,
  })
}
