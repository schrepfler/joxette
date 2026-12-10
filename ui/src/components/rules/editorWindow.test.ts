// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, renderHook, waitFor } from '@testing-library/react'
import { createElement, type ReactNode } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { streamTimelineApi } from '../../api/streamTimeline'
import { DEFAULT_SPAN_MS, goLive } from '../../stores/timeWindow'
import { EDITOR_DEFAULT_SPAN_MS, editorWindow, useEditorWindow } from './editorWindow'

const NOW = Date.UTC(2026, 11, 10, 12)
const HOUR = 3_600_000

describe('editorWindow', () => {
  it.each([
    ['a fixed app window', { live: false, from: NOW - 5 * HOUR, to: NOW - HOUR, spanMs: 4 * HOUR }, null, { from: NOW - 5 * HOUR, to: NOW - HOUR }],
    ['a live span the user chose', { live: true, from: null, to: null, spanMs: 6 * HOUR }, null, { from: NOW - 6 * HOUR, to: NOW }],
    ['the default live span: last 24 h', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS }, null,
      { from: NOW - EDITOR_DEFAULT_SPAN_MS, to: NOW }],
    ['…clipped to the recorded range', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS },
      { from: new Date(NOW - 3 * HOUR).toISOString(), to: new Date(NOW).toISOString() }, { from: NOW - 3 * HOUR, to: NOW }],
    ['…and never wider than 24 h', { live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS },
      { from: new Date(NOW - 90 * 24 * HOUR).toISOString(), to: null }, { from: NOW - EDITOR_DEFAULT_SPAN_MS, to: NOW }],
  ] as const)('%s', (_n, state, range, expected) => {
    expect(editorWindow(state, range, NOW)).toEqual(expected)
  })
})

describe('useEditorWindow', () => {
  afterEach(() => { vi.restoreAllMocks(); goLive(DEFAULT_SPAN_MS) })
  const source = { kind: 'topics' as const, topics: ['feed'] }
  const setup = () => {
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const wrapper = ({ children }: { children: ReactNode }) => createElement(QueryClientProvider, { client: qc }, children)
    return { qc, wrapper }
  }

  it('no window until the range answers; a range refetch does not move it; Refresh does', async () => {
    goLive(DEFAULT_SPAN_MS)
    let now = NOW
    vi.spyOn(Date, 'now').mockImplementation(() => now)
    const range = vi.spyOn(streamTimelineApi, 'range').mockResolvedValue({ from: new Date(NOW - 3 * HOUR).toISOString(), to: null })
    const { qc, wrapper } = setup()
    const { result, rerender } = renderHook(({ refresh }) => useEditorWindow(source, true, refresh), { wrapper, initialProps: { refresh: 0 } })
    expect(result.current).toBeNull()
    await waitFor(() => expect(result.current).toEqual({ from: NOW - 3 * HOUR, to: NOW }))
    const first = result.current
    now = NOW + HOUR
    await act(async () => { await qc.refetchQueries({ queryKey: ['rule-editor', 'range'] }) })
    expect(range).toHaveBeenCalledTimes(2)
    expect(result.current).toBe(first)
    rerender({ refresh: 1 })
    expect(result.current).toEqual({ from: NOW - 3 * HOUR, to: NOW + HOUR })
  })

  it('a span the user chose needs no range lookup', () => {
    goLive(6 * HOUR)
    vi.spyOn(Date, 'now').mockReturnValue(NOW)
    const range = vi.spyOn(streamTimelineApi, 'range')
    const { wrapper } = setup()
    const { result } = renderHook(() => useEditorWindow(source, true, 0), { wrapper })
    expect(result.current).toEqual({ from: NOW - 6 * HOUR, to: NOW })
    expect(range).not.toHaveBeenCalled()
  })

  it('nothing while not in window mode', () => {
    const range = vi.spyOn(streamTimelineApi, 'range')
    const { wrapper } = setup()
    const { result } = renderHook(() => useEditorWindow(source, false, 0), { wrapper })
    expect(result.current).toBeNull()
    expect(range).not.toHaveBeenCalled()
  })
})
