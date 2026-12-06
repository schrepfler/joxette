import { useMemo } from 'react'
import type { TraceSummary } from '../api/telemetry'
import { useTimeWindow } from '../stores/timeWindow'
import { MAX_TRACE_WINDOW_MS, useTraceList } from './useTraces'

export function filterToWindow<T extends { startedAt: string }>(rows: T[], fromMs: number, toMs: number): T[] {
  return rows.filter(r => {
    const t = Date.parse(r.startedAt)
    return t >= fromMs && t <= toMs
  })
}

export function traceIdsByRunId(summaries: TraceSummary[]): Map<number, string> {
  const out = new Map<number, string>()
  for (const s of summaries) if (s.runId != null) out.set(s.runId, s.traceId)
  return out
}

const TRACE_LIMIT = 1000 // the server's MAX_TRACE_LIMIT

/**
 * History-table rows that started inside the shared window, plus a link to each run's trace.
 * Until sub-project 5 rows carry the history id, which maintenance spans repeat as joxette.run.id.
 * A failed trace lookup (for example 503) leaves traceIdFor returning null; the rows still render.
 */
export function useWindowedHistory<T extends { id: number; startedAt: string }>(rows: T[] | undefined, spanName: string) {
  const win = useTimeWindow()
  const traces = useTraceList(win, spanName, TRACE_LIMIT)
  const byRunId = useMemo(() => traceIdsByRunId(traces.data ?? []), [traces.data])
  // trace lookup only covers the last 7 days of the window
  const lookupFrom = Math.max(win.from, win.to - MAX_TRACE_WINDOW_MS)
  const truncated = (traces.data?.length ?? 0) >= TRACE_LIMIT
  return {
    rows: filterToWindow(rows ?? [], win.from, win.to),
    traceIdFor: (id: number): string | null => byRunId.get(id) ?? null,
    truncated,
    /** Tooltip for a row without a trace link, or undefined when there is nothing to explain. */
    missingTraceTitle: (startedAt: string): string | undefined =>
      Date.parse(startedAt) < lookupFrom
        ? 'Trace lookup covers the last 7 days of the window'
        : truncated ? `Trace list truncated at ${TRACE_LIMIT} runs in this window` : undefined,
    beyondLookup: (startedAt: string): boolean => Date.parse(startedAt) < lookupFrom,
  }
}
