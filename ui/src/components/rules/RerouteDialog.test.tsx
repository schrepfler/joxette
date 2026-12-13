// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { configApi, topicsApi } from '../../api/client'
import { streamTimelineApi } from '../../api/streamTimeline'
import { RerouteDialog } from './RerouteDialog'

afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.unstubAllGlobals() })

const job = (over: object = {}) => ({
  id: 'j1', topic: 'feed.fixture', from: null, to: null, wholeTopic: true, scope: ['index', 'messageTypes'], sourceTypes: [],
  status: 'PENDING', node: null, createdAt: '2026-12-12T10:00:00Z', startedAt: null, finishedAt: null,
  progress: { chunksDone: 0, messagesTotal: 0, messagesDone: 0, currentChunk: null, segment: null, etaSeconds: null },
  counts: {}, knownEntitiesApproximate: false, knownEntitiesStale: false, confirmPreLedgerErasures: false,
  cancelRequested: false, error: null, ...over,
})

const problem = (status: number, body: object) =>
  new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/problem+json' } })

function setup(opts: { backend?: string; fetchImpl?: (url: string, init?: RequestInit) => Promise<Response> } = {}) {
  vi.spyOn(configApi, 'getRuntime').mockResolvedValue({ deployment: { catalogBackend: opts.backend ?? 'embedded' }, domain: {} } as never)
  vi.spyOn(topicsApi, 'get').mockResolvedValue({ topic: 'feed.fixture', mode: 'both', paused: false, active: true })
  vi.spyOn(streamTimelineApi, 'range').mockResolvedValue({ from: '2026-01-01T00:00:00Z', to: '2026-12-01T00:00:00Z' })
  const fetchMock = vi.fn(opts.fetchImpl ?? (async () => new Response(JSON.stringify(job()), { status: 202 })))
  vi.stubGlobal('fetch', fetchMock)
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <RerouteDialog topic="feed.fixture" from="2026-12-01T00:00:00Z" to="2026-12-08T00:00:00Z" onClose={() => {}} />
    </QueryClientProvider>)
  return fetchMock
}

const startButton = () => screen.getByRole('button', { name: 'Start' }) as HTMLButtonElement
const posted = (f: ReturnType<typeof vi.fn>) => JSON.parse((f.mock.calls.find(c => (c[1] as RequestInit | undefined)?.method === 'POST')![1] as RequestInit).body as string)

describe('RerouteDialog', () => {
  it('wholeTopicHidesScopeAndSendsFlag', async () => {
    const f = setup()
    expect(screen.getByText('Entity ids and metadata index')).toBeTruthy()
    expect(screen.getByText(/chunk applies pause recording for up to 2 s at a time, at most every 10 s/)).toBeTruthy()
    fireEvent.click(await screen.findByRole('radio', { name: /All recorded history \(from 2026-01-01 00:00:00 UTC to now\)/ }))
    expect(screen.queryByText('Entity ids and metadata index')).toBeNull()
    await waitFor(() => expect(startButton().disabled).toBe(false))
    fireEvent.click(startButton())
    await waitFor(() => expect(f).toHaveBeenCalled())
    const body = posted(f)
    expect(body.wholeTopic).toBe(true)
    expect(body.scope).toBeUndefined()
    expect(body.from).toBeUndefined()
  })

  it('preLedgerCheckboxRequired', async () => {
    let n = 0
    const f = setup({
      fetchImpl: async (_url, init) => (init?.method !== 'POST' ? new Response(JSON.stringify({ messages: 1, estimatedSeconds: 1, messagesPerHour: 1 }), { status: 200 }) : n++ === 0
        ? problem(400, { detail: 'Validation failed', completeFrom: '2026-12-10T08:00:00Z', errors: [{ field: 'confirmPreLedgerErasures',
          message: 'must be true: the window starts before the erasure ledger was installed, so earlier erasures may be undone' }] })
        : new Response(JSON.stringify(job({ confirmPreLedgerErasures: true })), { status: 202 })),
    })
    await waitFor(() => expect(startButton().disabled).toBe(false))
    fireEvent.click(startButton())
    const box = await screen.findByRole('checkbox', { name: 'I have repeated those erasure requests or accept the risk.' })
    expect(screen.getByRole('alert').textContent).toContain(
      'Erasures and truncations made before 2026-12-10 08:00:00 UTC are not recorded: re-routing this window can re-create entities that were erased or truncated then.')
    await waitFor(() => expect(startButton().disabled).toBe(true))
    fireEvent.click(box)
    await waitFor(() => expect(startButton().disabled).toBe(false))
    fireEvent.click(startButton())
    const posts = () => f.mock.calls.filter(c => (c[1] as RequestInit | undefined)?.method === 'POST')
    await waitFor(() => expect(posts()).toHaveLength(2))
    expect(JSON.parse((posts()[0][1] as RequestInit).body as string).confirmPreLedgerErasures).toBeUndefined()
    expect(JSON.parse((posts()[1][1] as RequestInit).body as string).confirmPreLedgerErasures).toBe(true)
  })

  it('disabledOnNonEmbeddedCatalog', async () => {
    setup({ backend: 'postgresql' })
    expect(await screen.findByText('Rebuilds run only with the embedded catalog for now')).toBeTruthy()
    expect(startButton().disabled).toBe(true)
  })

  it('shows the reason of a 409', async () => {
    setup({ fetchImpl: async () => problem(409, { detail: 'A job is already active for this topic', reason: 'active-job', errorCode: 'ERR_CONFLICT' }) })
    await waitFor(() => expect(startButton().disabled).toBe(false))
    fireEvent.click(startButton())
    expect((await screen.findByRole('alert')).textContent).toContain('A job is already active for this topic (active-job)')
  })

  it('shows the estimate line from the server', async () => {
    setup({ fetchImpl: async url => (url.includes('/reroute-jobs/estimate')
      ? new Response(JSON.stringify({ messages: 1234567, estimatedSeconds: 12700, messagesPerHour: 350000 }), { status: 200 })
      : new Response(JSON.stringify(job()), { status: 202 })) })
    expect(await screen.findByText('About 1,234,567 messages, about 3.5 hours at the measured rate.')).toBeTruthy()
  })

  it.each([[90, '2 minutes'], [30, '1 minute'], [7199, '120 minutes'], [7200, '2.0 hours']])(
    'formats %i s as %s', async (seconds, text) => {
      setup({ fetchImpl: async () => new Response(JSON.stringify({ messages: 5, estimatedSeconds: seconds, messagesPerHour: 1 }), { status: 200 }) })
      expect(await screen.findByText(`About 5 messages, about ${text} at the measured rate.`)).toBeTruthy()
    })

  it('shows no line and keeps Start enabled when the estimate fails', async () => {
    const f = setup({ fetchImpl: async url => (url.includes('/reroute-jobs/estimate')
      ? problem(503, { detail: 'down' })
      : new Response(JSON.stringify(job()), { status: 202 })) })
    await waitFor(() => expect(f.mock.calls.some(c => String(c[0]).includes('/reroute-jobs/estimate'))).toBe(true))
    await waitFor(() => expect(startButton().disabled).toBe(false))
    expect(screen.queryByText(/at the measured rate/)).toBeNull()
  })

  it('sends the abort signal and asks for no estimate until the instants are full ISO', async () => {
    const f = setup({ fetchImpl: async url => (url.includes('/reroute-jobs/estimate')
      ? new Response(JSON.stringify({ messages: 1, estimatedSeconds: 1, messagesPerHour: 1 }), { status: 200 })
      : new Response(JSON.stringify(job()), { status: 202 })) })
    await screen.findByText(/at the measured rate/)
    const calls = () => f.mock.calls.filter(c => String(c[0]).includes('/reroute-jobs/estimate'))
    expect((calls()[0][1] as RequestInit).signal).toBeInstanceOf(AbortSignal)
    const before = calls().length
    fireEvent.change(screen.getByLabelText('From'), { target: { value: '2026-12-01' } })
    await new Promise(r => setTimeout(r, 600))
    expect(calls().length).toBe(before)
  })

  it('arms the estimate debounce once per input change, not once per render', async () => {
    const spy = vi.spyOn(globalThis, 'setTimeout')
    const f = setup({ fetchImpl: async url => (url.includes('/reroute-jobs/estimate')
      ? new Response(JSON.stringify({ messages: 1, estimatedSeconds: 1, messagesPerHour: 1 }), { status: 200 })
      : new Response(JSON.stringify(job()), { status: 202 })) })
    await screen.findByText(/at the measured rate/)
    await new Promise(r => setTimeout(r, 1500))   // real timers: ~3 debounce periods
    const armed = spy.mock.calls.filter(c => c[1] === 400).length
    expect(armed).toBeLessThanOrEqual(2)   // mount, plus the settled value; a looping debounce arms ~4 more
    expect(f.mock.calls.filter(c => String(c[0]).includes('/reroute-jobs/estimate')).length).toBe(1)
  })
})
