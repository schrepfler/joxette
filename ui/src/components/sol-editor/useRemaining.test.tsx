// @vitest-environment jsdom
import { act, cleanup, renderHook } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cassettesApi, type SolGroupsBody, type SolGroupsResult } from '../../api/client'
import { groupsResult } from './testFixtures'
import { PREVIEW_DEBOUNCE_MS } from './useStreamPreview'
import { useRemaining, type RemainingScan } from './useRemaining'

const scan: RemainingScan = { entityType: 'order', speed: 1 }

interface Call { type: string; body: SolGroupsBody; signal: AbortSignal; resolve: (r: SolGroupsResult) => void; reject: (e: unknown) => void }
let calls: Call[]

beforeEach(() => {
  vi.useFakeTimers()
  calls = []
  vi.spyOn(cassettesApi, 'solGroups').mockImplementation((type, body, signal) =>
    new Promise<SolGroupsResult>((resolve, reject) => { calls.push({ type, body, signal: signal!, resolve, reject }) }))
})
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks() })

const advance = (ms = PREVIEW_DEBOUNCE_MS) => act(async () => { await vi.advanceTimersByTimeAsync(ms) })
const render = (query: string | null, s: RemainingScan = scan) =>
  renderHook((p: { query: string | null; s: RemainingScan }) => useRemaining(p.s, p.query), { initialProps: { query, s } })

describe('useRemaining', () => {
  it('asks for the first 100 after the debounce, with the window, types and tried values', async () => {
    const full = { ...scan, speed: 2, from: 'f', to: 't', messageTypes: ['a'], params: { cap: '2s' } }
    const { result } = render('match a', full)
    expect(result.current).toBe('loading')
    await advance(PREVIEW_DEBOUNCE_MS - 1)
    expect(calls).toHaveLength(0)
    await advance(1)
    expect(calls).toHaveLength(1)
    expect(calls[0].type).toBe('order')
    expect(calls[0].body).toEqual({
      query: 'match a', maxSequences: 100, speed: 2, from: 'f', to: 't', messageTypes: ['a'], params: { cap: '2s' },
    })
    await act(async () => { calls[0].resolve(groupsResult({ remaining: 0, scanned: 100, hasMore: true })) })
    expect(result.current).toEqual({ remaining: 0, scanned: 100, hasMore: true })
  })

  it('asks nothing for null', async () => {
    const { result } = render(null)
    await advance()
    expect(calls).toHaveLength(0)
    expect(result.current).toBeNull()
  })

  it('aborts the older request and ignores its answer', async () => {
    const { result, rerender } = render('match a')
    await advance()
    rerender({ query: 'match b', s: scan })
    expect(calls[0].signal.aborted).toBe(true)
    expect(result.current).toBe('loading')
    await advance()
    await act(async () => { calls[0].reject(new DOMException('aborted', 'AbortError')) })
    expect(result.current).toBe('loading')
    await act(async () => { calls[1].resolve(groupsResult({ remaining: 7 })) })
    expect(result.current).toMatchObject({ remaining: 7 })
  })

  it('does not ask again for an equal scan in a new object, and aborts on null', async () => {
    const { result, rerender } = render('match a', { ...scan, messageTypes: ['a'] })
    await advance()
    rerender({ query: 'match a', s: { ...scan, messageTypes: ['a'] } })
    await advance()
    expect(calls).toHaveLength(1)
    rerender({ query: null, s: scan })
    expect(calls[0].signal.aborted).toBe(true)
    expect(result.current).toBeNull()
  })

  it('says failed when the request fails', async () => {
    const { result } = render('match a')
    await advance()
    await act(async () => { calls[0].reject(new Error('down')) })
    expect(result.current).toBe('failed')
  })
})
