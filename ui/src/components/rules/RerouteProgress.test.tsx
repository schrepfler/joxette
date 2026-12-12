// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { RerouteProgress } from './RerouteProgress'

const job = (over: object = {}) => ({
  id: 'j1', topic: 't', from: null, to: null, wholeTopic: true, scope: ['index'], sourceTypes: [],
  status: 'RUNNING', node: null, createdAt: '2026-12-12T10:00:00Z', startedAt: null, finishedAt: null,
  progress: { chunksDone: 1, messagesTotal: 200, messagesDone: 50, currentChunk: null,
    segment: { index: 3, count: 12, from: '2026-11-01T00:00:00Z', to: '2026-11-08T00:00:00Z' }, etaSeconds: 120 },
  counts: { messagesRead: 50, idsChanged: 4, messageTypesChanged: 0, entityRowsInserted: 1, entityRowsDeleted: 1,
    skippedErased: 0, skippedExpired: 0, skippedTruncated: 0, pauses: 2, pausedMillis: 3000 },
  knownEntitiesApproximate: false, knownEntitiesStale: false, confirmPreLedgerErasures: false, cancelRequested: false,
  error: null, ...over,
})

/** A plain object, not a Response: its body stream resolves on real I/O, which fake timers don't flush. */
const reply = (j: object) => ({ ok: true, status: 200, json: async () => j }) as unknown as Response
const mount = () => render(
  <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
    <RerouteProgress jobId="j1" />
  </QueryClientProvider>)

beforeEach(() => { vi.useFakeTimers() })
afterEach(() => { cleanup(); vi.useRealTimers(); vi.unstubAllGlobals() })

describe('RerouteProgress', () => {
  it('progressShowsSegmentAndPolls', async () => {
    const responses = [job(), job({ progress: { ...job().progress, messagesDone: 150 } }), job({ status: 'SUCCEEDED' })]
    let i = 0
    const f = vi.fn(async () => reply(responses[Math.min(i++, responses.length - 1)]))
    vi.stubGlobal('fetch', f)
    mount()
    await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    expect(screen.getByText('segment 3 of 12, 2026-11-01 – 2026-11-08')).toBeTruthy()
    expect(screen.getByText('50 of 200 messages')).toBeTruthy()
    expect(screen.getByRole('progressbar').getAttribute('aria-valuenow')).toBe('25')
    expect(screen.getByRole('button', { name: 'Cancel' })).toBeTruthy()
    await act(async () => { await vi.advanceTimersByTimeAsync(2000) })
    expect(f).toHaveBeenCalledTimes(2)
    await vi.waitFor(() => expect(screen.getByRole('progressbar').getAttribute('aria-valuenow')).toBe('75'))
    await act(async () => { await vi.advanceTimersByTimeAsync(2000) })
    expect(f).toHaveBeenCalledTimes(3)
    await vi.waitFor(() => expect(screen.getByText(/4 entity ids changed/)).toBeTruthy())
    // terminal: polling stops
    await act(async () => { await vi.advanceTimersByTimeAsync(10_000) })
    expect(f).toHaveBeenCalledTimes(3)
    expect(screen.queryByRole('button', { name: 'Cancel' })).toBeNull()
  })

  it('shows the waiting reason', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => reply(job({ status: 'WAITING_LOCK' }))))
    mount()
    await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    expect(screen.getByRole('status').textContent).toMatch(/Waiting for compaction/)
  })

  it('interruptedOffersResume', async () => {
    const f = vi.fn(async (_u: string, init?: RequestInit) =>
      reply(init?.method === 'POST' ? job({ status: 'PENDING' }) : job({ status: 'INTERRUPTED' })))
    vi.stubGlobal('fetch', f)
    mount()
    await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    fireEvent.click(screen.getByRole('button', { name: 'Resume' }))
    await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    expect(f.mock.calls.some(c => c[0].endsWith('/reroute-jobs/j1/resume') && c[1]?.method === 'POST')).toBe(true)
    expect(screen.queryByRole('button', { name: 'Resume' })).toBeNull()
  })

  it('offers Rebuild known entities when approximate', async () => {
    const f = vi.fn(async () => reply(job({ status: 'SUCCEEDED', knownEntitiesApproximate: true })))
    vi.stubGlobal('fetch', f)
    mount()
    await act(async () => { await vi.advanceTimersByTimeAsync(0) })
    expect(screen.getByRole('button', { name: 'Rebuild known entities' })).toBeTruthy()
  })
})
