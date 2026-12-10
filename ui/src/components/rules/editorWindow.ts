import { useState } from 'react'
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

/** Whether {@link editorWindow} needs the recorded range (the app default live span: last 24 h clipped to it). */
export const needsRange = (state: TimeWindowState): boolean => state.live && state.spanMs === DEFAULT_SPAN_MS

/**
 * Spec 7.3, the sample must not drift while editing: the window is computed once, when window mode is entered
 * (`enabled`), when the window store changes, when the source changes, or on `refresh` (Refresh sample) — never because
 * time passed or the range was fetched again. In the default live case it waits for the range (null until then), so no
 * preview of an unclipped window is sent first. Null while `enabled` is false.
 */
export function useEditorWindow(source: StreamSource, enabled = true, refresh = 0): { from: number; to: number } | null {
  const state = useTimeWindowState()
  const sourceKey = JSON.stringify(source)
  const withRange = enabled && needsRange(state)
  const range = useQuery({
    queryKey: ['rule-editor', 'range', sourceKey],
    queryFn: ({ signal }) => streamTimelineApi.range(source, signal),
    enabled: withRange,
    staleTime: Infinity,
    refetchOnWindowFocus: false,
  })
  // a failed lookup falls back to the unclipped last 24 h
  const rangeReady = !withRange || range.isFetched || range.isError
  const key = `${JSON.stringify(state)}|${sourceKey}|${refresh}`
  const [win, setWin] = useState<{ key: string; value: { from: number; to: number } } | null>(null)
  if (!enabled) {
    if (win !== null) setWin(null)
    return null
  }
  if (rangeReady && win?.key !== key) {
    const value = editorWindow(state, range.data ?? null, Date.now())
    setWin({ key, value })
    return value
  }
  return win?.key === key ? win.value : null
}
