// @vitest-environment jsdom
import { act, cleanup, renderHook } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cassettesApi, type SolBatchResult } from '../../api/client'
import { useReplayTime } from './useReplayTime'

const total = (replayedTotalMs: number) => ({ replayedTotalMs, totalSequences: 100 }) as SolBatchResult
beforeEach(() => { vi.useFakeTimers() })
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks() })
const scan = { entityType: 'order', speed: 1, sample: 7 }

describe('useReplayTime', () => {
  it('compares the first 100 entities with and without the edit, without example rows', async () => {
    const ask = vi.spyOn(cassettesApi, 'solExamples').mockImplementation(async (_t, q) => total(q === 'a' ? 9000 : 2000))
    const { result } = renderHook(() => useReplayTime({ ...scan }, 'a', 'b'))
    expect(result.current).toBe('loading')
    await act(async () => { await vi.advanceTimersByTimeAsync(300) })
    expect(result.current).toEqual({ before: 9000, after: 2000, scanned: 100 })
    expect(ask).toHaveBeenCalledTimes(2)
    expect(ask).toHaveBeenCalledWith('order', 'b', expect.objectContaining({ maxSequences: 100, exampleLimit: 0, sample: 7 }))
  })
  it('asks nothing without an edit, and says when it failed', async () => {
    const ask = vi.spyOn(cassettesApi, 'solExamples').mockRejectedValue(new Error('no'))
    const { result, rerender } = renderHook((p: { to: string | null }) => useReplayTime(scan, 'a', p.to), { initialProps: { to: null as string | null } })
    await act(async () => { await vi.advanceTimersByTimeAsync(300) })
    expect(ask).not.toHaveBeenCalled()
    expect(result.current).toBeNull()
    rerender({ to: 'b' })
    await act(async () => { await vi.advanceTimersByTimeAsync(300) })
    expect(result.current).toBe('failed')
  })
})
