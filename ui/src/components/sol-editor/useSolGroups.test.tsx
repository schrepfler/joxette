// @vitest-environment jsdom
import { act, renderHook } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cassettesApi, type SolGroupsBody, type SolGroupsResult } from '../../api/client'
import { ApiProblem } from '../../api/problem'
import { groupsResult } from './testFixtures'
import { GROUPS_MAX, useSolGroups, type SolGroupsInput } from './useSolGroups'

const base: SolGroupsInput = { entityType: 'order', query: 'match a', speed: 1, enabled: true }

interface Call { type: string; body: SolGroupsBody; signal: AbortSignal; resolve: (r: SolGroupsResult) => void; reject: (e: unknown) => void }
let calls: Call[]
let client: QueryClient

beforeEach(() => {
  vi.useFakeTimers()
  calls = []
  client = new QueryClient()
  vi.spyOn(cassettesApi, 'solGroups').mockImplementation((type, body, signal) =>
    new Promise<SolGroupsResult>((resolve, reject) => { calls.push({ type, body, signal: signal!, resolve, reject }) }))
})
afterEach(() => { client.clear(); vi.useRealTimers(); vi.restoreAllMocks() })

const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>
const flush = () => act(async () => { await vi.advanceTimersByTimeAsync(0) })
const settle = async (r: SolGroupsResult) => { calls.at(-1)!.resolve(r); await flush() }
const fail = async (e: unknown) => { calls.at(-1)!.reject(e); await flush() }
const render = (input: SolGroupsInput = base) =>
  renderHook((p: SolGroupsInput) => useSolGroups(p), { initialProps: input, wrapper })
const busy = new ApiProblem(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE', detail: 'busy' })
const extents = () => calls.map((c) => c.body.maxSequences)

describe('useSolGroups', () => {
  it.each([['disabled', { ...base, enabled: false }], ['blank', { ...base, query: ' \n' }]])('asks nothing while %s', async (_, input) => {
    const { result: r } = render(input)
    await flush()
    expect(calls).toHaveLength(0)
    expect(r.current).toMatchObject({ result: null, loading: false, error: null, canScanMore: false })
  })

  it('asks for the first 500 with the whole request', async () => {
    const { result: r } = render({ ...base, speed: 2, from: 'f', to: 't', messageTypes: ['a'], groupBy: 'plan', measure: 'amount' })
    await flush()
    expect(calls).toHaveLength(1)
    expect(calls[0].type).toBe('order')
    expect(calls[0].body).toEqual({
      query: 'match a', speed: 2, from: 'f', to: 't', messageTypes: ['a'], maxSequences: 500, groupBy: 'plan', measure: 'amount',
    })
    expect(r.current.loading).toBe(true)
    const answer = groupsResult()
    await settle(answer)
    expect(r.current).toMatchObject({ loading: false, stale: false, canScanMore: true })
    expect(r.current.result).toBe(answer)
  })

  it('scans 500 more at a time up to 5000, keeping the table meanwhile', async () => {
    const { result: r } = render()
    await flush()
    const first = groupsResult()
    await settle(first)
    act(() => { r.current.scanMore(); r.current.scanMore() })
    await flush()
    expect(extents()).toEqual([500, 1000])
    expect(r.current.result).toBe(first)
    expect(r.current).toMatchObject({ loading: true, stale: false })
    act(() => r.current.scanMore())
    await flush()
    expect(calls).toHaveLength(2)
    for (let n = 1000; n < GROUPS_MAX; n += 500) {
      await settle(groupsResult({ scanned: n }))
      act(() => r.current.scanMore())
      await flush()
    }
    await settle(groupsResult({ scanned: GROUPS_MAX }))
    expect(extents().at(-1)).toBe(5000)
    expect(r.current.canScanMore).toBe(false)
    act(() => r.current.scanMore())
    await flush()
    expect(calls).toHaveLength(10)
  })

  it('says that the limit is reached from what was asked for, since pages can be short', async () => {
    const { result: r } = render()
    await flush()
    for (let n = 500; n < GROUPS_MAX; n += 500) {
      await settle(groupsResult({ scanned: n - 7 }))
      expect(r.current.limitReached).toBe(false)
      act(() => r.current.scanMore())
      await flush()
    }
    // the answer shown is still the one over 4500
    expect(r.current.limitReached).toBe(false)
    await settle(groupsResult({ scanned: 4990 }))
    expect(r.current).toMatchObject({ limitReached: true, canScanMore: false })
  })

  it('offers no more after the unit limit', async () => {
    const { result: r } = render()
    await flush()
    await settle(groupsResult({ unitLimitReached: true }))
    expect(r.current).toMatchObject({ limitReached: false, canScanMore: false })
  })

  it('stops when everything is scanned', async () => {
    const { result: r } = render()
    await flush()
    await settle(groupsResult({ hasMore: false }))
    expect(r.current.canScanMore).toBe(false)
    act(() => r.current.scanMore())
    await flush()
    expect(calls).toHaveLength(1)
  })

  it.each<[string, Partial<SolGroupsInput>, number]>([
    ['query', { query: 'match b' }, 500], ['speed', { speed: 2 }, 500], ['from', { from: 'f' }, 500], ['to', { to: 't' }, 500],
    ['types', { messageTypes: ['a'] }, 500], ['a parameter value', { params: { cap: '2min' } }, 500],
    ['group', { groupBy: 'plan' }, 1000], ['measure', { measure: 'amount' }, 1000],
  ])('after a change of %s asks for the right extent', async (_, change, extent) => {
    const { result: r, rerender } = render()
    await flush()
    await settle(groupsResult())
    act(() => r.current.scanMore())
    await flush()
    await settle(groupsResult({ scanned: 1000 }))
    rerender({ ...base, ...change })
    await flush()
    expect(extents()).toEqual([500, 1000, extent])
    expect(r.current).toMatchObject({ loading: true, stale: true })
  })

  it('another entity type starts empty at 500', async () => {
    const { result: r, rerender } = render()
    await flush()
    await settle(groupsResult())
    act(() => r.current.scanMore())
    await flush()
    rerender({ ...base, entityType: 'user' })
    await flush()
    expect(extents()).toEqual([500, 1000, 500])
    expect(r.current).toMatchObject({ result: null, loading: true })
  })

  it('going back to an earlier query starts at 500 again', async () => {
    const { result: r, rerender } = render()
    await flush()
    await settle(groupsResult())
    act(() => r.current.scanMore())
    await flush()
    await settle(groupsResult({ scanned: 1000 }))
    rerender({ ...base, query: 'match b' })
    await flush()
    await settle(groupsResult())
    rerender(base)
    await flush()
    expect(r.current.result!.scanned).toBe(500)
  })

  it('an equal but new messageTypes array changes nothing', async () => {
    const { rerender } = render({ ...base, messageTypes: ['a'] })
    await flush()
    await settle(groupsResult())
    rerender({ ...base, messageTypes: ['a'] })
    await flush()
    expect(calls).toHaveLength(1)
  })

  it('a failed scan more keeps the last table, and retry repeats the request', async () => {
    const { result: r } = render()
    await flush()
    const first = groupsResult()
    await settle(first)
    act(() => r.current.scanMore())
    await flush()
    await fail(busy)
    expect(r.current.result).toBe(first)
    expect(r.current.error).toMatchObject({ message: 'busy', code: 'ERR_UPSTREAM_UNAVAILABLE' })
    expect(r.current).toMatchObject({ loading: false, stale: false, canScanMore: false })
    act(() => r.current.retry())
    await flush()
    expect(extents()).toEqual([500, 1000, 1000])
    expect(r.current).toMatchObject({ loading: true, error: null })
    expect(r.current.result).toBe(first)
    await settle(groupsResult({ scanned: 1000 }))
    expect(r.current.result!.scanned).toBe(1000)
    expect(r.current.error).toBeNull()
  })

  it('a failed new query keeps the old table and calls it stale', async () => {
    const { result: r, rerender } = render()
    await flush()
    const first = groupsResult()
    await settle(first)
    rerender({ ...base, query: 'match (' })
    await flush()
    await fail(new ApiProblem(400, { errorCode: 'ERR_SOL_PARSE', detail: 'bad', position: 6 }))
    expect(r.current.result).toBe(first)
    expect(r.current).toMatchObject({ stale: true, loading: false, error: { message: 'bad', position: 6 } })
  })

  it('a reload refetches the current answer and drops every other one', async () => {
    const { result: r, rerender } = render()
    await flush()
    await settle(groupsResult())
    rerender({ ...base, groupBy: 'source' })
    await flush()
    const before = groupsResult({ groupBy: 'source' })
    await settle(before)
    act(() => r.current.reload())
    await flush()
    expect(calls).toHaveLength(3)
    expect(calls[2].body.groupBy).toBe('source')
    expect(r.current).toMatchObject({ loading: true, stale: true })
    expect(r.current.result).toBe(before)
    await settle(groupsResult({ groupBy: 'source' }))
    expect(r.current).toMatchObject({ loading: false, stale: false })
    // seen before the reload: asked for again
    rerender(base)
    await flush()
    expect(calls).toHaveLength(4)
    expect(r.current).toMatchObject({ loading: true, stale: true })
  })

  const refreshes = () => calls.map((c) => c.body.refresh)

  it('a reload asks for a refresh until one such request succeeds, and never twice', async () => {
    const { result: r, rerender } = render()
    await flush()
    await settle(groupsResult())
    act(() => r.current.reload())
    await flush()
    await fail(busy)
    act(() => r.current.retry())
    await flush()
    // superseded before its answer: the next one asks again
    rerender({ ...base, groupBy: 'source' })
    await flush()
    expect(calls[2].signal.aborted).toBe(true)
    await settle(groupsResult({ groupBy: 'source' }))
    await flush()
    expect(refreshes()).toEqual([undefined, true, true, true])
    expect(r.current).toMatchObject({ loading: false, stale: false })
    act(() => r.current.scanMore())
    await flush()
    expect(refreshes()).toEqual([undefined, true, true, true, undefined])
  })

  it('a reload while another refresh runs asks for its own', async () => {
    const { result: r } = render()
    await flush()
    await settle(groupsResult())
    act(() => r.current.reload())
    await flush()
    act(() => r.current.reload())
    await flush()
    calls[1].resolve(groupsResult())
    await flush()
    await settle(groupsResult())
    expect(refreshes()).toEqual([undefined, true, true])
    expect(r.current).toMatchObject({ loading: false, stale: false })
  })

  it('a reload that fails leaves the old numbers stale', async () => {
    const { result: r } = render()
    await flush()
    const before = groupsResult()
    await settle(before)
    act(() => r.current.reload())
    await flush()
    await fail(busy)
    expect(r.current).toMatchObject({ loading: false, stale: true, error: { message: 'busy' } })
    expect(r.current.result).toBe(before)
  })

  it('a reload while disabled asks nothing until enabled again', async () => {
    const { result: r, rerender } = render()
    await flush()
    await settle(groupsResult())
    rerender({ ...base, enabled: false })
    act(() => r.current.reload())
    await flush()
    expect(calls).toHaveLength(1)
    rerender(base)
    await flush()
    expect(calls).toHaveLength(2)
    expect(refreshes()).toEqual([undefined, true])
    expect(r.current).toMatchObject({ loading: true, stale: true })
  })

  it('cancels a superseded request, one left by its tab, and one unmounted', async () => {
    const { result: r, rerender, unmount } = render()
    await flush()
    rerender({ ...base, query: 'match b' })
    await flush()
    expect(calls[0].signal.aborted).toBe(true)
    rerender({ ...base, query: 'match b', enabled: false })
    await flush()
    expect(calls[1].signal.aborted).toBe(true)
    expect(r.current).toMatchObject({ loading: false, error: null })
    rerender({ ...base, query: 'match b' })
    await flush()
    expect(calls).toHaveLength(3)
    unmount()
    await flush()
    expect(calls[2].signal.aborted).toBe(true)
  })

  it('sends the values; equal ones in a new object ask nothing', async () => {
    const { rerender } = render({ ...base, params: { cap: '2min' } })
    await flush()
    expect(calls[0].body.params).toEqual({ cap: '2min' })
    await settle(groupsResult())
    rerender({ ...base, params: { cap: '2min' } })
    await flush()
    expect(calls).toHaveLength(1)
    rerender({ ...base, params: {} })
    await flush()
    expect(calls).toHaveLength(2)
    expect(calls[1].body.params).toBeUndefined()
  })
})
