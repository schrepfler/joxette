// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { RouterProvider, createMemoryHistory, createRouter } from '@tanstack/react-router'
import type { FC } from 'react'
import { InlineTimelineFrame } from '../components/stream/DatasetTimelines'
import { routeTree } from '../routeTree.gen'
import { ToastProvider } from '../components/Toast'
import { rerouteApi } from '../lib/rerouteJobs'

// The timeline itself is covered by StreamTimeline tests; here only whether the page mounts it.
vi.mock('../components/stream/StreamTimeline', () => ({
  StreamTimeline: (p: { lockSource?: boolean }) => <div data-testid="stream-timeline" data-locked={String(!!p.lockSource)} />,
}))

// Stand-in for the Records tab's facet column (the timelines no longer have one).
vi.mock('../components/DatasetSummaryPanel', () => ({ DatasetSummaryPanel: () => <aside data-testid="page-summary" /> }))

// The first test of a file pulls in a whole route chunk; under a parallel full run that outlasts 5 s.
vi.setConfig({ testTimeout: 30_000 })
const FIND = { timeout: 15_000 }

const Provider = RouterProvider as unknown as FC<{ router: unknown }>

// Every endpoint answers this: an empty page that is also a zeroed stats object.
const BODY = { data: [], hasMore: false, records: [], messages: [], messageCount: 0, rowCount: 0, fileCount: 0, sizeBytes: 0,
  inlinedRows: 0, totalRecords: 0, dimensions: {}, countByTopic: {} }

beforeEach(() => {
  vi.stubGlobal('fetch', vi.fn(async (url: RequestInfo | URL) => new Response(JSON.stringify(/\/(sources|brokers|topics|entities)(\?|$)/.test(String(url)) ? [] : BODY),
    { status: 200, headers: { 'Content-Type': 'application/json' } })))
})
afterEach(() => { cleanup(); vi.unstubAllGlobals(); vi.restoreAllMocks() })

function mount(path: string) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const router = createRouter({ routeTree, history: createMemoryHistory({ initialEntries: [path] }) })
  render(<QueryClientProvider client={qc}><ToastProvider><Provider router={router} /></ToastProvider></QueryClientProvider>)
  return router
}

const PAGES = [
  { name: 'entity', path: '/entities/order/o-1', link: 'Open full page timeline for o-1', full: '/entities/order/o-1/timeline' },
  { name: 'topic', path: '/topics/orders', link: 'Open full page timeline for orders', full: '/topics/orders/timeline' },
]

describe.each(PAGES)('$name page', ({ path, link, full }) => {
  it('opens on the Timeline tab with the timeline rendered inline', async () => {
    mount(path)
    expect(await screen.findByTestId('stream-timeline', {}, FIND)).toBeTruthy()
    expect(screen.getByTestId('stream-timeline').getAttribute('data-locked')).toBe('true')
    expect(screen.queryByText(/Open Timeline/)).toBeNull()
  })

  it('opens the replay panel from its own tab, not above the tabs', async () => {
    mount(path)
    await screen.findByTestId('stream-timeline')
    expect(screen.queryByText('Replay to Topic')).toBeNull()
    fireEvent.click(screen.getByRole('tab', { name: /Replay/ }))
    expect(await screen.findByText('Replay to Topic', {}, FIND)).toBeTruthy()
    await waitFor(() => expect(screen.queryByTestId('stream-timeline')).toBeNull())
  })

  it('shows the page-level summary on Records but not on the Timeline tab', async () => {
    mount(path)
    await screen.findByTestId('stream-timeline', {}, FIND)
    expect(screen.queryByTestId('page-summary')).toBeNull()
    fireEvent.click(screen.getByRole('tab', { name: /Records/ }))
    expect(await screen.findByTestId('page-summary', {}, FIND)).toBeTruthy()
  })

  it('unmounts the timeline on the Records tab', async () => {
    mount(path)
    await screen.findByTestId('stream-timeline', {}, FIND)
    fireEvent.click(screen.getByRole('tab', { name: /Records/ }))
    await waitFor(() => expect(screen.queryByTestId('stream-timeline')).toBeNull())
  })

  it('Open full page links to the full-page route with the search preserved', async () => {
    const q = 'from=2026-01-01T00:00:00.000Z&to=2026-01-01T01:00:00.000Z&p0.lanes=topic'
    mount(`${path}?${q}`)
    const a = await screen.findByRole('link', { name: link }, FIND)
    expect(a.textContent).toContain('Open full page')
    const href = a.getAttribute('href')!
    expect(href.startsWith(`${full}?`)).toBe(true)
    expect(href).toContain('p0.lanes=topic')
    expect(href).toContain('from=2026-01-01T00:00:00.000Z')
    expect(href).toContain('to=2026-01-01T01:00:00.000Z')
  })
})

describe('InlineTimelineFrame height', () => {
  const frameHeight = (top: number, inner: number) => {
    vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockReturnValue({ top } as DOMRect)
    vi.stubGlobal('innerHeight', inner)
    render(<InlineTimelineFrame><span /></InlineTimelineFrame>)
    return screen.getByTestId('inline-timeline')
  }
  afterEach(() => vi.restoreAllMocks())

  it('runs from the measured top to 16px above the window bottom', () => {
    expect(frameHeight(300, 1000).style.height).toBe('684px')
  })
  it('never drops below 480px', () => {
    expect(frameHeight(700, 784).style.height).toBe('480px')
  })
  it('re-measures on window resize', () => {
    const el = frameHeight(300, 1000)
    vi.stubGlobal('innerHeight', 900)
    act(() => { window.dispatchEvent(new Event('resize')) })
    expect(el.style.height).toBe('584px')
  })
})

describe('topic page Settings tab', () => {
  it('keeps recording settings and tagging rules off the page above the tabs', async () => {
    mount('/topics/orders')
    await screen.findByTestId('stream-timeline', {}, FIND)
    expect(screen.queryByText('Recording settings')).toBeNull()
    expect(screen.queryByText('Message tagging rules')).toBeNull()
    expect(screen.getByRole('tab', { name: /Timeline/ }).getAttribute('aria-selected')).toBe('true')
  })

  it('renders them on the Settings tab only, and drops the timeline', async () => {
    mount('/topics/orders')
    await screen.findByTestId('stream-timeline', {}, FIND)
    fireEvent.click(screen.getByRole('tab', { name: /Settings/ }))
    expect(await screen.findByText('Recording settings', {}, FIND)).toBeTruthy()
    expect(screen.getByText('Message tagging rules')).toBeTruthy()
    expect(screen.queryByTestId('page-summary')).toBeNull()
    await waitFor(() => expect(screen.queryByTestId('stream-timeline')).toBeNull())
  })

  it('shows the active re-route job above the history', async () => {
    const job = { id: 'j1', topic: 'orders', from: null, to: null, wholeTopic: true, scope: [], sourceTypes: [], status: 'RUNNING',
      node: null, createdAt: '2026-12-12T10:00:00Z', startedAt: null, finishedAt: null,
      progress: { chunksDone: 0, messagesTotal: 10, messagesDone: 5, currentChunk: null, segment: null, etaSeconds: null },
      counts: { pauses: 0, pausedMillis: 0 }, knownEntitiesApproximate: false, knownEntitiesStale: false,
      confirmPreLedgerErasures: false, cancelRequested: false, error: null }
    vi.spyOn(rerouteApi, 'list').mockResolvedValue([job] as never)
    vi.spyOn(rerouteApi, 'get').mockResolvedValue(job as never)
    mount('/topics/orders')
    await screen.findByTestId('stream-timeline', {}, FIND)
    fireEvent.click(screen.getByRole('tab', { name: /Settings/ }))
    const panel = await screen.findByRole('region', { name: 'Re-route progress' }, FIND)
    expect(panel.textContent).toContain('5 of 10 messages')
    expect(screen.getByRole('list', { name: 'Re-route history' })).toBeTruthy()
  })

  it('has no Settings tab on the entity page', async () => {
    mount('/entities/order/o-1')
    await screen.findByTestId('stream-timeline', {}, FIND)
    expect(screen.queryByRole('tab', { name: /Settings/ })).toBeNull()
  })
})
