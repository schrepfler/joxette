import { useMemo } from 'react'
import { useQuery } from '@tanstack/react-query'
import { streamTimelineApi, type StreamRange, type StreamSource } from '../../api/streamTimeline'
import { DEFAULT_SPAN_MS, resolveWindow, useTimeWindowState, type TimeWindowState } from '../../stores/timeWindow'

export const EDITOR_DEFAULT_SPAN_MS = 24 * 60 * 60 * 1000

/**
 * Spec 7.1 (amended 2026-12-10): the app's current time window when one is set — a fixed window, or a live span the user
 * chose (a span other than the app default) — else the last 24 h clipped to the source's recorded range. The one place
 * every rule editor takes its `data=window` range from.
 */
export function editorWindow(state: TimeWindowState, range: StreamRange | null | undefined, now: number): { from: number; to: number } {
  if (!state.live || state.spanMs !== DEFAULT_SPAN_MS) {
    const w = resolveWindow(state, now)
    return { from: w.from, to: w.to }
  }
  const first = range?.from ? Date.parse(range.from) : NaN
  const from = Number.isFinite(first) ? Math.max(now - EDITOR_DEFAULT_SPAN_MS, first) : now - EDITOR_DEFAULT_SPAN_MS
  // a source whose first row is less than a minute old still gets a minute
  return { from: Math.min(from, now - 60_000), to: now }
}

/**
 * Resolved once per window-store change or range answer (a live window does not move on every render, which would
 * re-sample). `enabled: false` skips the range lookup (the editor is not in `data=window`).
 */
export function useEditorWindow(source: StreamSource, enabled = true): { from: number; to: number } {
  const state = useTimeWindowState()
  const range = useQuery({
    queryKey: ['rule-editor', 'range', JSON.stringify(source)],
    queryFn: ({ signal }) => streamTimelineApi.range(source, signal),
    enabled,
    staleTime: 60_000,
  })
  return useMemo(() => editorWindow(state, range.data, Date.now()), [state, range.data])
}
