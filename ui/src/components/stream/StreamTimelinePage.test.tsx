// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { FC } from 'react'
import { RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter } from '@tanstack/react-router'
import { streamTimelineApi, type DensityResponse, type StreamEvent } from '../../api/streamTimeline'
import { cassettesApi, topicsApi } from '../../api/client'
import { DEFAULT_SPAN_MS, setWindow, timeWindowStore, URL_SPAN_BOUNDS } from '../../stores/timeWindow'
import { URL_WRITE_SETTLE_MS } from '../TimeWindowUrlSync'
import { FakeEventSource } from '../../test/fakeEventSource'
import { StreamTimelinePage } from './StreamTimelinePage'
import { encodeSource } from './streamUrlState'

const Provider = RouterProvider as unknown as FC<{ router: unknown }>

const T1 = Date.UTC(2026, 0, 1, 12)
const T0 = T1 - 3_600_000
const ev = (offset: number, t: number): StreamEvent => ({
  topic: 'orders', partition: 0, offset, timestamp: new Date(t).toISOString(), recordedAt: new Date(t).toISOString(),
  key: `k${offset}`, messageType: 'Created', lane: 'orders', colour: null, entity: null, preview: '{"status":"PAID"}',
})
const EVENTS = [ev(1, T0 + 600_000), ev(2, T0 + 1_200_000), ev(3, T0 + 1_800_000)]
const DENSITY: DensityResponse = {
  from: '', to: '', stepSeconds: 60, lanesBy: 'topic', colourBy: null, other: null,
  lanes: [{ lane: 'orders', total: 3, pinned: false, buckets: EVENTS.map(e => ({ t: Date.parse(e.timestamp), count: 1, byColour: {} })) }],
}
const STAGE_W = 1200

let densitySpy: MockInstance<typeof streamTimelineApi.density>

function mountPage(path: string) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const root = createRootRoute()
  const index = createRoute({ getParentRoute: () => root, path: '/',
    component: () => <QueryClientProvider client={qc}><StreamTimelinePage /></QueryClientProvider> })
  const router = createRouter({ routeTree: root.addChildren([index]), history: createMemoryHistory({ initialEntries: [path] }) })
  render(<Provider router={router} />)
  return router
}
const params = (r: ReturnType<typeof mountPage>) => new URLSearchParams(r.history.location.search)
const TWO = '/?p0.src=topics:orders&p0.lanes=topic&p1.src=topics:payments&p1.lanes=topic'

beforeEach(() => {
  vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() {} })
  vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockReturnValue(STAGE_W)
  vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(null)
  FakeEventSource.install()
  densitySpy = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(DENSITY)
  vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: EVENTS, cursor: null, hasMore: false })
  vi.spyOn(streamTimelineApi, 'eventRecord').mockResolvedValue(null)
  vi.spyOn(streamTimelineApi, 'fields').mockResolvedValue({ paths: [], entityTypes: [], messageTypes: false, sampled: 0 })
  vi.spyOn(topicsApi, 'list').mockResolvedValue([])
  localStorage.clear()
  setWindow(T0, T1, URL_SPAN_BOUNDS)
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  timeWindowStore.setState(() => ({ live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS }))
})

describe('StreamTimelinePage', () => {
  it('stacks panels under one window bar, each with its own data', async () => {
    mountPage(TWO)
    expect(await screen.findAllByTestId(/^stream-panel-\d$/)).toHaveLength(2)
    expect(screen.getAllByTestId('stream-fit')).toHaveLength(1)
    expect(screen.getAllByTestId('stream-back')).toHaveLength(1)
    await waitFor(() => expect(new Set(densitySpy.mock.calls.map(c => encodeSource(c[0].source)))).toEqual(
      new Set(['topics:orders', 'topics:payments'])))
  })

  it('moves and removes panels through their headers', async () => {
    const router = mountPage(TWO)
    fireEvent.click(await screen.findByRole('button', { name: 'Move timeline 2 up' }))
    await waitFor(() => expect(params(router).get('p0.src')).toBe('topics:payments'))
    fireEvent.click(screen.getByRole('button', { name: 'Remove timeline 2' }))
    await waitFor(() => expect(params(router).get('p1.src')).toBeNull())
    expect(screen.queryByRole('button', { name: /Remove timeline/ })).toBeNull()   // one panel: no headers
  })

  it('a single panel is the default view', async () => {
    mountPage('/?src=topics:orders&lanes=topic')
    expect(await screen.findAllByTestId(/^stream-panel-\d$/)).toHaveLength(1)
  })

  it('titles each panel by its source and collapses one without touching the other', async () => {
    mountPage(TWO)
    expect(await screen.findByText('Timeline 1 · orders')).toBeTruthy()
    expect(screen.getByText('Timeline 2 · payments')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Collapse timeline 1' }))
    expect(within(screen.getByTestId('stream-panel-0')).queryByTestId('stream-timeline')).toBeNull()
    expect(within(screen.getByTestId('stream-panel-1')).getByTestId('stream-timeline')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Expand timeline 1' }))
    expect(within(screen.getByTestId('stream-panel-0')).getByTestId('stream-timeline')).toBeTruthy()
  })

  it('Fit spans every panel\'s source and Back returns to the shared view before it', async () => {
    vi.spyOn(cassettesApi, 'getTopicSummary').mockImplementation(async t => (t === 'orders'
      ? { from: '2025-12-01T00:00:00Z', to: '2025-12-01T01:00:00Z' } : { from: '2025-12-02T00:00:00Z', to: '2025-12-02T01:00:00Z' }) as never)
    mountPage(TWO)
    await screen.findAllByTestId(/^stream-panel-\d$/)
    expect((screen.getByTestId('stream-back') as HTMLButtonElement).disabled).toBe(true)
    fireEvent.click(screen.getByTestId('stream-fit'))
    await waitFor(() => expect(timeWindowStore.state.to).toBeGreaterThan(Date.parse('2025-12-02T01:00:00Z')))
    expect(timeWindowStore.state.from).toBeLessThan(Date.parse('2025-12-01T00:00:00Z'))
    await waitFor(() => expect((screen.getByTestId('stream-back') as HTMLButtonElement).disabled).toBe(false))
    fireEvent.click(screen.getByTestId('stream-back'))
    expect(timeWindowStore.state).toMatchObject({ from: T0, to: T1 })
  })

  it('one side panel at a time: the latest selection wins even when an older panel\'s ?sel= write is still pending', async () => {
    const router = mountPage(`${TWO}&p0.sel=orders:0:1`)
    const [p0, p1] = await screen.findAllByTestId(/^stream-panel-\d$/)
    await within(p0).findByTestId('stream-side-panel')
    // Panel 1 steps from the page (its ?sel= write is pending), then panel 2 selects from its own canvas.
    fireEvent.keyDown(window, { key: 'ArrowRight' })
    fireEvent.keyDown(within(p1).getByTestId('stream-canvas'), { key: 'ArrowRight' })
    // A URL write in panel 2 lands its selection at once; panel 1's pending write must not land after it.
    fireEvent.change(within(p1).getByRole('combobox', { name: 'Lanes' }), { target: { value: 'partition' } })
    await act(async () => { await new Promise(r => setTimeout(r, URL_WRITE_SETTLE_MS * 3)) })
    expect(params(router).get('p0.sel')).toBeNull()
    expect(params(router).get('p1.sel')).toBe('orders:0:1')
    expect(screen.getAllByTestId('stream-side-panel')).toHaveLength(1)
    expect(within(p1).getByTestId('stream-side-panel')).toBeTruthy()
  })

  it('an arrow key pressed outside every panel steps only the panel with the open selection', async () => {
    const router = mountPage(`${TWO}&p1.sel=orders:0:1`)
    const [, p1] = await screen.findAllByTestId(/^stream-panel-\d$/)
    await within(p1).findByTestId('stream-side-panel')
    fireEvent.keyDown(window, { key: 'ArrowRight' })
    await waitFor(() => expect(params(router).get('p1.sel')).toBe('orders:0:2'))
    expect(params(router).get('p0.sel')).toBeNull()
    expect(screen.getAllByTestId('stream-side-panel')).toHaveLength(1)
  })
})
