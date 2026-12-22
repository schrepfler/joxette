// @vitest-environment jsdom
import { act, renderHook } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cassettesApi, type SolBatchResult, type SolExamplesPageBody } from '../../api/client'
import { ApiProblem } from '../../api/problem'
import {
  PREVIEW_DEBOUNCE_MS, RESTORE_MAX_PAGES, useStreamPreview, type StreamPreviewInput,
} from './useStreamPreview'

const base: StreamPreviewInput = {
  entityType: 'fixture', query: 'A B', speed: 1, includeUnmatched: false, enabled: true,
}

/** A page whose rows are `ids`; `next` omitted = the last page. */
const page = (ids: string[], next?: string) => ({
  examples: ids.map((entityId) => ({ entityId })), totalSequences: ids.length, nextCursor: next, pagesScanned: 1,
}) as unknown as SolBatchResult

interface Call { body: SolExamplesPageBody; signal: AbortSignal; resolve: (r: SolBatchResult) => void; reject: (e: unknown) => void }
let calls: Call[]
let client: QueryClient

beforeEach(() => {
  vi.useFakeTimers()
  calls = []
  client = new QueryClient()
  vi.spyOn(cassettesApi, 'solExamplesPage').mockImplementation((_t, body, signal) =>
    new Promise<SolBatchResult>((resolve, reject) => { calls.push({ body, signal: signal!, resolve, reject }) }))
})
afterEach(() => { client.clear(); vi.useRealTimers(); vi.restoreAllMocks() })

const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>
const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms) })
const settle = (c: Call, r: SolBatchResult) => act(async () => { c.resolve(r); await vi.advanceTimersByTimeAsync(0) })
const fail = (c: Call, e: unknown) => act(async () => { c.reject(e); await vi.advanceTimersByTimeAsync(0) })
const render = (input: StreamPreviewInput = base) =>
  renderHook((p: StreamPreviewInput) => useStreamPreview(p), { initialProps: input, wrapper })
const ids = (rows: { entityId: string }[]) => rows.map((r) => r.entityId)

describe('useStreamPreview', () => {
  it('appends the next page on fetchMore; result is the last page', async () => {
    const { result: r } = render()
    await advance(0)
    expect(calls).toHaveLength(1)
    expect(calls[0].body).toMatchObject({ query: 'A B', speed: 1, includeUnmatched: false })
    expect(calls[0].body.cursor ?? null).toBeNull()
    expect(calls[0].signal).toBeInstanceOf(AbortSignal)
    await settle(calls[0], page(['a', 'b'], 'c1'))
    expect(ids(r.current.rows)).toEqual(['a', 'b'])
    expect(r.current.hasMore).toBe(true)
    expect(r.current.pagesLoaded).toBe(1)
    expect(r.current.resultQuery).toBe('A B')

    act(() => r.current.fetchMore())
    await advance(0)
    expect(calls).toHaveLength(2)
    expect(calls[1].body.cursor).toBe('c1')
    const last = page(['c'])
    await settle(calls[1], last)
    expect(ids(r.current.rows)).toEqual(['a', 'b', 'c'])
    expect(r.current.result).toBe(last)
    expect(r.current.hasMore).toBe(false)
    expect(r.current.pagesLoaded).toBe(2)

    act(() => r.current.fetchMore())
    await advance(0)
    expect(calls).toHaveLength(2)
  })

  it('debounces the query text only; other key parts refetch at once', async () => {
    const { result: r, rerender } = render()
    await advance(0)
    await settle(calls[0], page(['a']))
    rerender({ ...base, query: 'A' })
    await advance(100)
    rerender({ ...base, query: 'A C' })
    expect(r.current.pending).toBe(true)
    await advance(PREVIEW_DEBOUNCE_MS - 1)
    expect(calls).toHaveLength(1)
    await advance(1)
    expect(calls.map((c) => c.body.query)).toEqual(['A B', 'A C'])
    await settle(calls[1], page(['b']))
    expect(r.current.pending).toBe(false)
    expect(r.current.resultQuery).toBe('A C')

    rerender({ ...base, query: 'A C', speed: 2 })
    await advance(0)
    expect(calls).toHaveLength(3)
    expect(calls[2].body).toMatchObject({ query: 'A C', speed: 2 })
    rerender({ ...base, query: 'A C', speed: 2, includeUnmatched: true })
    await advance(0)
    expect(calls).toHaveLength(4)
    expect(calls[3].body.includeUnmatched).toBe(true)
  })

  it('keeps the old rows while a changed query loads, and never shows its in-flight next page', async () => {
    const { result: r, rerender } = render()
    await advance(0)
    await settle(calls[0], page(['a'], 'c1'))
    act(() => r.current.fetchMore())
    await advance(0)
    expect(calls).toHaveLength(2)

    rerender({ ...base, query: 'X' })
    await advance(PREVIEW_DEBOUNCE_MS)
    expect(calls).toHaveLength(3)
    expect(calls[2].body.cursor ?? null).toBeNull()
    expect(calls[1].signal.aborted).toBe(true)
    expect(ids(r.current.rows)).toEqual(['a'])
    expect(r.current.pending).toBe(true)

    await settle(calls[1], page(['old-page-2']))
    expect(ids(r.current.rows)).toEqual(['a'])
    await settle(calls[2], page(['x']))
    expect(ids(r.current.rows)).toEqual(['x'])
    expect(r.current.resultQuery).toBe('X')
  })

  it('restarts from page 1 once when a cursor is rejected', async () => {
    const { result: r } = render()
    await advance(0)
    await settle(calls[0], page(['a'], 'c1'))
    act(() => r.current.fetchMore())
    await advance(0)
    await fail(calls[1], new ApiProblem(400, { errorCode: 'ERR_INVALID_CURSOR', detail: 'bad cursor' }))
    await advance(0)
    expect(calls).toHaveLength(3)
    expect(calls[2].body.cursor ?? null).toBeNull()
    await settle(calls[2], page(['a2'], 'c2'))
    await advance(1000)
    expect(calls).toHaveLength(3)
    expect(ids(r.current.rows)).toEqual(['a2'])
    expect(r.current.pagesLoaded).toBe(1)
    expect(r.current.error).toBeNull()
  })

  it('reports a parse error with its query text and keeps the last good rows', async () => {
    const { result: r, rerender } = render()
    await advance(0)
    await settle(calls[0], page(['a']))
    rerender({ ...base, query: 'A (' })
    await advance(PREVIEW_DEBOUNCE_MS)
    await fail(calls[1], new ApiProblem(400, { errorCode: 'ERR_SOL_PARSE', detail: 'bad', position: 2 }))
    expect(calls).toHaveLength(2)
    expect(r.current.error).toEqual({ message: 'bad', position: 2, code: 'ERR_SOL_PARSE' })
    expect(r.current.errorQuery).toBe('A (')
    expect(r.current.pending).toBe(false)
    expect(ids(r.current.rows)).toEqual(['a'])
    expect(r.current.resultQuery).toBe('A B')

    rerender({ ...base, query: '  ' })
    expect(r.current.error).toBeNull()
    expect(r.current.pending).toBe(false)
    await advance(PREVIEW_DEBOUNCE_MS * 2)
    expect(calls).toHaveLength(2)
  })

  it('a failed next page is a retryable moreError, not an error; retryMore appends it', async () => {
    const { result: r } = render()
    await advance(0)
    await settle(calls[0], page(['a'], 'c1'))
    act(() => r.current.fetchMore())
    await advance(0)
    await fail(calls[1], new ApiProblem(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE', detail: 'busy' }))
    expect(r.current.error).toBeNull()
    expect(r.current.pending).toBe(false)
    expect(r.current.moreError).toMatchObject({ message: 'busy' })
    expect(ids(r.current.rows)).toEqual(['a'])
    expect(r.current.hasMore).toBe(true)

    act(() => r.current.retryMore())
    await advance(0)
    expect(calls).toHaveLength(3)
    expect(calls[2].body.cursor).toBe('c1')
    await settle(calls[2], page(['b']))
    expect(ids(r.current.rows)).toEqual(['a', 'b'])
    expect(r.current.moreError).toBeNull()
    expect(r.current.error).toBeNull()
  })

  it('does not fetch while disabled', async () => {
    render({ ...base, enabled: false })
    await advance(PREVIEW_DEBOUNCE_MS * 2)
    expect(calls).toHaveLength(0)
  })

  it(`restore(30) fetches ${RESTORE_MAX_PAGES} pages one after another`, async () => {
    let inFlight = 0
    let maxInFlight = 0
    vi.mocked(cassettesApi.solExamplesPage).mockImplementation(async (_t, body) => {
      inFlight++
      maxInFlight = Math.max(maxInFlight, inFlight)
      await Promise.resolve()
      inFlight--
      const n = body.cursor ? Number(body.cursor) : 0
      calls.push({ body } as Call)
      return page([`e${n}`], String(n + 1))
    })
    const { result: r } = render()
    await act(async () => { await r.current.restore(30) })
    await advance(0)
    expect(calls).toHaveLength(RESTORE_MAX_PAGES)
    expect(maxInFlight).toBe(1)
    expect(r.current.pagesLoaded).toBe(RESTORE_MAX_PAGES)
    expect(ids(r.current.rows)).toHaveLength(RESTORE_MAX_PAGES)
    expect(r.current.hasMore).toBe(true)
  })

  it('restore stops at the last page', async () => {
    vi.mocked(cassettesApi.solExamplesPage).mockImplementation(async (_t, body) => {
      const n = body.cursor ? Number(body.cursor) : 0
      calls.push({ body } as Call)
      return n < 2 ? page([`e${n}`], String(n + 1)) : page([`e${n}`])
    })
    const { result: r } = render()
    await act(async () => { await r.current.restore(10) })
    await advance(0)
    expect(calls).toHaveLength(3)
    expect(r.current.pagesLoaded).toBe(3)
    expect(r.current.hasMore).toBe(false)
  })

  it('restore stops when the hook unmounts', async () => {
    const { result: r, unmount } = render()
    let done = false
    act(() => { void r.current.restore(20).then(() => { done = true }) })
    await advance(0)
    await settle(calls[0], page(['a'], '1'))
    await advance(0)
    expect(calls).toHaveLength(2)
    unmount()
    await settle(calls[1], page(['b'], '2'))
    await advance(1000)
    expect(calls).toHaveLength(2)
    expect(done).toBe(true)
  })

  it('restore keeps going across a rerender with an equal but new messageTypes array', async () => {
    const input = { ...base, messageTypes: ['t'] }
    const { result: r, rerender } = render(input)
    act(() => { void r.current.restore(3) })
    await advance(0)
    rerender({ ...input, messageTypes: ['t'] })
    await settle(calls[0], page(['a'], '1'))
    await advance(0)
    rerender({ ...input, messageTypes: ['t'] })
    expect(calls).toHaveLength(2)
    await settle(calls[1], page(['b'], '2'))
    await advance(0)
    expect(calls).toHaveLength(3)
    await settle(calls[2], page(['c'], '3'))
    await advance(0)
    expect(calls).toHaveLength(3)
    expect(r.current.pagesLoaded).toBe(3)
  })

  it('two fetchMore calls in one tick send one request for the next page', async () => {
    const { result: r } = render()
    await advance(0)
    await settle(calls[0], page(['a'], 'c1'))
    act(() => { r.current.fetchMore(); r.current.fetchMore() })
    await advance(0)
    expect(calls).toHaveLength(2)
    expect(calls[1].signal.aborted).toBe(false)
    await settle(calls[1], page(['b']))
    expect(ids(r.current.rows)).toEqual(['a', 'b'])
  })

  it('renders a cached key synchronously on remount without a request', async () => {
    const first = render()
    await advance(0)
    await settle(calls[0], page(['a'], 'c1'))
    act(() => first.result.current.fetchMore())
    await advance(0)
    await settle(calls[1], page(['b']))
    first.unmount()

    const seen: string[][] = []
    renderHook(() => {
      const s = useStreamPreview(base)
      seen.push(ids(s.rows))
      return s
    }, { wrapper })
    expect(seen[0]).toEqual(['a', 'b'])
    await advance(PREVIEW_DEBOUNCE_MS * 2)
    expect(calls).toHaveLength(2)
  })

  it('does not refetch a stale cached query on remount', async () => {
    const first = render()
    await advance(0)
    await settle(calls[0], page(['a'], 'c1'))
    act(() => first.result.current.fetchMore())
    await advance(0)
    await settle(calls[1], page(['b'], 'c2'))
    await advance(31 * 60_000)                  // the data is past its stale time, still cached (observed)
    first.unmount()

    const { result: r } = render()
    await advance(PREVIEW_DEBOUNCE_MS * 2)
    expect(calls).toHaveLength(2)
    expect(ids(r.current.rows)).toEqual(['a', 'b'])
  })

  it('does not refetch a stale cached key when the editor switches back to it', async () => {
    const { result: r, rerender } = render()
    await advance(0)
    await settle(calls[0], page(['a'], 'c1'))
    act(() => r.current.fetchMore())
    await advance(0)
    await settle(calls[1], page(['b'], 'c2'))
    await advance(31 * 60_000)                  // key A observed past its stale time

    rerender({ ...base, speed: 2 })
    await advance(0)
    expect(calls).toHaveLength(3)
    await settle(calls[2], page(['x']))
    rerender(base)                              // back to key A, still cached
    await advance(PREVIEW_DEBOUNCE_MS * 2)
    expect(calls).toHaveLength(3)
    expect(ids(r.current.rows)).toEqual(['a', 'b'])
  })

  it('runNow on an unchanged query reloads from page 1; on a changed one it skips the debounce', async () => {
    const { result: r, rerender } = render()
    await advance(0)
    await settle(calls[0], page(['a'], 'c1'))
    act(() => r.current.fetchMore())
    await advance(0)
    await settle(calls[1], page(['b'], 'c2'))
    expect(r.current.pagesLoaded).toBe(2)

    act(() => r.current.runNow())
    await advance(0)
    expect(calls).toHaveLength(3)
    expect(calls[2].body.cursor ?? null).toBeNull()
    expect(r.current.pending).toBe(true)
    await settle(calls[2], page(['a2'], 'c1'))
    expect(ids(r.current.rows)).toEqual(['a2'])
    expect(r.current.pagesLoaded).toBe(1)

    rerender({ ...base, query: 'A C' })
    act(() => r.current.runNow())
    await advance(0)
    expect(calls).toHaveLength(4)
    expect(calls[3].body.query).toBe('A C')
    await advance(PREVIEW_DEBOUNCE_MS)
    expect(calls).toHaveLength(4)
  })

  it('stopRestore lets the page in flight finish and loads no further one; a new restore continues', async () => {
    const { result: r } = render()
    await advance(0)
    await settle(calls[0], page(['a'], 'c1'))
    let first = false
    act(() => { void r.current.restore(4).then(() => { first = true }) })
    await advance(0)
    expect(calls).toHaveLength(2)
    act(() => r.current.stopRestore())
    await settle(calls[1], page(['b'], 'c2'))
    expect(first).toBe(true)
    expect(calls[1].signal.aborted).toBe(false)
    expect(calls).toHaveLength(2)
    expect(ids(r.current.rows)).toEqual(['a', 'b'])
    act(() => { void r.current.restore(4) })
    await advance(0)
    expect(calls[2].body.cursor).toBe('c2')
    await settle(calls[2], page(['c'], 'c3'))
    await settle(calls[3], page(['d'], 'c4'))
    expect(calls).toHaveLength(4)
    expect(r.current.pagesLoaded).toBe(4)
  })

  const cap = { name: 'cap', type: 'duration' as const, default: '5min' }
  const paramProblem = (params = [cap]) => new ApiProblem(400, { errorCode: 'ERR_SOL_PARAM', detail: 'unknown parameter x', param: 'x', params })

  it('debounces the text and the values together: an edit of both asks once', async () => {
    const { result: r, rerender } = render()
    await advance(0)
    expect('params' in JSON.parse(JSON.stringify(calls[0].body))).toBe(false)
    await settle(calls[0], page(['a'], 'c1'))
    rerender({ ...base, params: { cap: '2min' } })
    expect(r.current).toMatchObject({ pending: true, newer: true })
    await advance(200)
    rerender({ ...base, query: 'A C', params: { cap: '2min' } })
    await advance(PREVIEW_DEBOUNCE_MS - 1)
    expect(calls).toHaveLength(1)
    await advance(1)
    expect(calls).toHaveLength(2)
    expect(calls[1].body).toMatchObject({ query: 'A C', params: { cap: '2min' } })
    expect(calls[1].body.cursor ?? null).toBeNull()
    expect(ids(r.current.rows)).toEqual(['a'])
    expect(r.current).toMatchObject({ newer: false, debouncedQuery: 'A C', debouncedParams: { cap: '2min' } })
    // equal values in a new object ask nothing
    rerender({ ...base, query: 'A C', params: { cap: '2min' } })
    await settle(calls[1], page(['b'], 'c2'))
    await advance(1000)
    expect(calls).toHaveLength(2)
    // the next page has the values too
    act(() => r.current.fetchMore())
    await advance(0)
    expect(calls[2].body).toMatchObject({ cursor: 'c2', params: { cap: '2min' } })
    // another value drops that page and starts at page 1
    rerender({ ...base, query: 'A C', params: { cap: '3min' } })
    await advance(PREVIEW_DEBOUNCE_MS)
    expect(calls[2].signal.aborted).toBe(true)
    expect(calls[3].body).toMatchObject({ params: { cap: '3min' } })
    expect(calls[3].body.cursor ?? null).toBeNull()
    await settle(calls[2], page(['late']))
    expect(ids(r.current.rows)).toEqual(['b'])
  })

  it('on hold it asks nothing, not even on runNow, and keeps its rows', async () => {
    const { result: r, rerender } = render()
    await advance(0)
    await settle(calls[0], page(['a']))
    rerender({ ...base, query: 'A C' })
    await advance(100)
    rerender({ ...base, query: 'A C', hold: true })
    act(() => r.current.runNow())
    await advance(1000)
    expect(calls).toHaveLength(1)
    expect(r.current).toMatchObject({ pending: false, newer: true })
    expect(ids(r.current.rows)).toEqual(['a'])
    rerender({ ...base, query: 'A C' })
    await advance(PREVIEW_DEBOUNCE_MS)
    expect(calls.map((c) => c.body.query)).toEqual(['A B', 'A C'])
  })

  it('params are the last answer\'s or problem\'s: they stay while another query loads or does not parse', async () => {
    const { result: r, rerender } = render()
    expect(r.current.params).toEqual([])
    await advance(0)
    const first = [cap]
    await settle(calls[0], { ...page(['a']), params: first })
    expect(r.current.params).toBe(first)
    rerender({ ...base, query: 'A (' })
    await advance(PREVIEW_DEBOUNCE_MS)
    expect(r.current.params).toBe(first)
    await fail(calls[1], new ApiProblem(400, { errorCode: 'ERR_SOL_PARSE', detail: 'bad', position: 2 }))
    expect(r.current.params).toBe(first)
    rerender({ ...base, query: 'A D', params: { x: 1 } })
    await advance(PREVIEW_DEBOUNCE_MS)
    const now = [{ ...cap, name: 'limit' }]
    await fail(calls[2], paramProblem(now))
    expect(r.current.params).toBe(now)
    rerender({ ...base, query: ' ' })
    expect(r.current.params).toEqual([])
  })

  it('a parameter problem is gone once the text or a value changes', async () => {
    const { result: r, rerender } = render({ ...base, params: { x: 1 } })
    await advance(0)
    await fail(calls[0], paramProblem())
    expect(r.current.error).toMatchObject({ code: 'ERR_SOL_PARAM', message: 'unknown parameter x', params: [cap] })
    expect(r.current.errorQuery).toBe('A B')
    rerender(base)
    expect(r.current.error).toBeNull()
    expect(r.current.errorQuery).toBeNull()
    await advance(PREVIEW_DEBOUNCE_MS)
    expect(r.current.error).toBeNull()
    expect(calls).toHaveLength(2)
  })
})
