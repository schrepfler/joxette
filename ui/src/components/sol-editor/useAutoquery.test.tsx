// @vitest-environment jsdom
import { act, renderHook } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cassettesApi, type SolBatchResult } from '../../api/client'
import { ApiProblem } from '../../api/problem'
import { AUTOQUERY_DEBOUNCE_MS, useAutoquery, type AutoqueryInput } from './useAutoquery'

const base: AutoqueryInput = { entityType: 'fixture', query: 'A B', maxSequences: 500, exampleLimit: 25, speed: 1 }
const result = (n: number) => ({ n }) as unknown as SolBatchResult

interface Call { query: string; signal: AbortSignal; resolve: (r: SolBatchResult) => void; reject: (e: unknown) => void }
let calls: Call[]

beforeEach(() => {
  vi.useFakeTimers()
  calls = []
  vi.spyOn(cassettesApi, 'solExamples').mockImplementation((_t, query, opts) =>
    new Promise<SolBatchResult>((resolve, reject) => {
      calls.push({ query, signal: opts!.signal!, resolve, reject })
    }))
})
afterEach(() => { vi.useRealTimers(); vi.restoreAllMocks() })

const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms) })

describe('useAutoquery', () => {
  it('debounces three edits into one call with the last text', async () => {
    const { rerender } = renderHook((p: AutoqueryInput) => useAutoquery(p), { initialProps: { ...base, query: 'a' } })
    await advance(100)
    rerender({ ...base, query: 'ab' })
    await advance(100)
    rerender({ ...base, query: 'abc' })
    await advance(AUTOQUERY_DEBOUNCE_MS - 1)
    expect(calls).toHaveLength(0)
    await advance(1)
    expect(calls.map((c) => c.query)).toEqual(['abc'])
  })

  it('aborts the previous request and ignores its stale response', async () => {
    const { result: r, rerender } = renderHook((p: AutoqueryInput) => useAutoquery(p), { initialProps: base })
    await advance(AUTOQUERY_DEBOUNCE_MS)
    rerender({ ...base, query: 'A' })
    expect(calls[0].signal.aborted).toBe(true)
    await advance(AUTOQUERY_DEBOUNCE_MS)
    expect(calls).toHaveLength(2)
    await act(async () => { calls[0].resolve(result(1)) })
    expect(r.current.result).toBeNull()
    await act(async () => { calls[1].resolve(result(2)) })
    expect(r.current.result).toEqual(result(2))
    expect(r.current.resultQuery).toBe('A')
  })

  it('is pending from the first change until the response settles', async () => {
    const { result: r } = renderHook(() => useAutoquery(base))
    expect(r.current.pending).toBe(true)
    await advance(AUTOQUERY_DEBOUNCE_MS)
    expect(r.current.pending).toBe(true)
    await act(async () => { calls[0].resolve(result(1)) })
    expect(r.current.pending).toBe(false)
  })

  it('reports a parse error and keeps the last good result', async () => {
    const { result: r, rerender } = renderHook((p: AutoqueryInput) => useAutoquery(p), { initialProps: base })
    await advance(AUTOQUERY_DEBOUNCE_MS)
    await act(async () => { calls[0].resolve(result(1)) })
    rerender({ ...base, query: 'A (' })
    await advance(AUTOQUERY_DEBOUNCE_MS)
    await act(async () => {
      calls[1].reject(new ApiProblem(400, { errorCode: 'ERR_SOL_PARSE', detail: 'bad', position: 7 }))
    })
    expect(r.current.error).toEqual({ message: 'bad', position: 7, code: 'ERR_SOL_PARSE' })
    expect(r.current.result).toEqual(result(1))
    expect(r.current.resultQuery).toBe('A B')
    expect(r.current.pending).toBe(false)
  })

  it('keeps the last result on a network error', async () => {
    const { result: r, rerender } = renderHook((p: AutoqueryInput) => useAutoquery(p), { initialProps: base })
    await advance(AUTOQUERY_DEBOUNCE_MS)
    await act(async () => { calls[0].resolve(result(1)) })
    rerender({ ...base, query: 'B' })
    await advance(AUTOQUERY_DEBOUNCE_MS)
    await act(async () => { calls[1].reject(new TypeError('offline')) })
    expect(r.current.error).toEqual({ message: 'offline', position: null, code: null })
    expect(r.current.result).toEqual(result(1))
  })

  it('does not call the server for a blank query and clears the error', async () => {
    const { result: r, rerender } = renderHook((p: AutoqueryInput) => useAutoquery(p), { initialProps: base })
    await advance(AUTOQUERY_DEBOUNCE_MS)
    await act(async () => { calls[0].reject(new ApiProblem(400, { errorCode: 'ERR_SOL_PARSE', detail: 'bad', position: 1 })) })
    expect(r.current.error).not.toBeNull()
    rerender({ ...base, query: '   ' })
    expect(r.current.pending).toBe(false)
    await advance(AUTOQUERY_DEBOUNCE_MS * 2)
    expect(calls).toHaveLength(1)
    expect(r.current.error).toBeNull()
  })

  it('never reports an AbortError as an error', async () => {
    const { result: r } = renderHook(() => useAutoquery(base))
    await advance(AUTOQUERY_DEBOUNCE_MS)
    await act(async () => { calls[0].reject(new DOMException('aborted', 'AbortError')) })
    expect(r.current.error).toBeNull()
  })

  it('re-runs when the speed changes', async () => {
    const { rerender } = renderHook((p: AutoqueryInput) => useAutoquery(p), { initialProps: base })
    await advance(AUTOQUERY_DEBOUNCE_MS)
    rerender({ ...base, speed: 2 })
    await advance(AUTOQUERY_DEBOUNCE_MS)
    expect(calls).toHaveLength(2)
  })

  it('runNow calls immediately', async () => {
    const { result: r } = renderHook(() => useAutoquery(base))
    act(() => r.current.runNow())
    expect(calls).toHaveLength(1)
    await advance(AUTOQUERY_DEBOUNCE_MS * 2)
    expect(calls).toHaveLength(1)
  })
})
