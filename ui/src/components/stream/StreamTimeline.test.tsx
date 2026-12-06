// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { FC, ReactNode } from 'react'
import { RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter } from '@tanstack/react-router'
import { streamTimelineApi, type DensityResponse, type StreamEvent } from '../../api/streamTimeline'
import { cassettesApi, topicsApi } from '../../api/client'
import { DEFAULT_SPAN_MS, setWindow, timeWindowStore, URL_SPAN_BOUNDS } from '../../stores/timeWindow'
import { FakeEventSource } from '../../test/fakeEventSource'
import { StreamTimeline, type SummaryContext } from './StreamTimeline'
import { DatasetSummaryPanel } from '../DatasetSummaryPanel'
import { TRACE_RADIUS_MS } from './streamView'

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

let eventsSpy: MockInstance<typeof streamTimelineApi.events>

function mount(path: string, summary?: (ctx: SummaryContext) => ReactNode) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const Page = () => (
    <QueryClientProvider client={qc}>
      <StreamTimeline initialSource={null} defaultLanesBy="topic" summary={summary} />
    </QueryClientProvider>
  )
  const root = createRootRoute()
  const index = createRoute({ getParentRoute: () => root, path: '/', component: Page })
  const router = createRouter({ routeTree: root.addChildren([index]), history: createMemoryHistory({ initialEntries: [path] }) })
  render(<Provider router={router} />)
  return router
}

const sel = (router: ReturnType<typeof mount>) => new URLSearchParams(router.history.location.search).get('sel')

beforeEach(() => {
  vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() {} })
  vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(null)
  FakeEventSource.install()
  vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(DENSITY)
  eventsSpy = vi.spyOn(streamTimelineApi, 'events').mockImplementation(async (_q, _f, _t, opts) =>
    (opts.find ? { events: [EVENTS[2]], cursor: null, hasMore: false } : { events: EVENTS, cursor: null, hasMore: false }))
  vi.spyOn(streamTimelineApi, 'eventRecord').mockResolvedValue(null)
  vi.spyOn(topicsApi, 'list').mockResolvedValue([])
  setWindow(T0, T1, URL_SPAN_BOUNDS)
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  timeWindowStore.setState(() => ({ live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS }))
})

describe('StreamTimeline', () => {
  it('opens the selected event from the URL, steps with the arrows and closes with Esc', async () => {
    const router = mount('/?src=topics:orders&sel=orders:0:2')
    await screen.findByTestId('stream-side-panel')
    expect(screen.getByTestId('stream-side-panel').textContent).toContain('orders · p0 · 2')

    fireEvent.keyDown(window, { key: 'ArrowRight' })
    await waitFor(() => expect(sel(router)).toBe('orders:0:3'))
    fireEvent.keyDown(window, { key: 'ArrowLeft' })
    await waitFor(() => expect(sel(router)).toBe('orders:0:2'))

    fireEvent.keyDown(window, { key: 'Escape' })
    await waitFor(() => expect(screen.queryByTestId('stream-side-panel')).toBeNull())
    expect(sel(router)).toBeNull()
  })

  it.each([
    ['Shift', { shiftKey: true }], ['Alt', { altKey: true }], ['Meta', { metaKey: true }], ['Ctrl', { ctrlKey: true }],
  ])('leaves %s+arrow alone', async (_, mods) => {
    const router = mount('/?src=topics:orders&sel=orders:0:2')
    await screen.findByTestId('stream-side-panel')
    fireEvent.keyDown(window, { key: 'ArrowRight', ...mods })
    fireEvent.keyDown(window, { key: 'Escape', ...mods })
    expect(sel(router)).toBe('orders:0:2')
    expect(screen.getByTestId('stream-side-panel')).toBeTruthy()
  })

  it('leaves arrows typed into an input, and keys another handler claimed', async () => {
    const router = mount('/?src=topics:orders&sel=orders:0:2')
    await screen.findByTestId('stream-side-panel')
    fireEvent.keyDown(screen.getByLabelText('Add filter'), { key: 'ArrowRight' })
    const claimed = new KeyboardEvent('keydown', { key: 'ArrowRight', bubbles: true, cancelable: true })
    claimed.preventDefault()
    act(() => { window.dispatchEvent(claimed) })
    expect(sel(router)).toBe('orders:0:2')
  })

  it('reports a Fit with no recorded range instead of failing', async () => {
    vi.spyOn(cassettesApi, 'getTopicSummary').mockRejectedValue(new Error('HTTP 404 Not Found: '))
    mount('/?src=topics:orders')
    fireEvent.click(await screen.findByTestId('stream-fit'))
    await screen.findByText('No recorded range to fit')
  })

  it('lists find results and selects the one clicked', async () => {
    const router = mount('/?src=topics:orders')
    await waitFor(() => expect(eventsSpy).toHaveBeenCalled())
    const input = screen.getByRole('textbox', { name: 'Find' })
    fireEvent.change(input, { target: { value: 'k3' } })
    fireEvent.keyDown(input, { key: 'Enter' })
    const result = await screen.findByTestId('stream-find-result')
    expect(eventsSpy).toHaveBeenCalledWith(expect.anything(), T0, T1, { limit: 50, find: 'key:k3' })
    fireEvent.click(result)
    await waitFor(() => expect(sel(router)).toBe('orders:0:3'))
    await screen.findByTestId('stream-side-panel')
    expect(screen.queryByTestId('stream-find-result')).toBeNull()
  })

  it('adds a key chip from the side panel', async () => {
    const router = mount('/?src=topics:orders&sel=orders:0:2')
    fireEvent.click(await screen.findByText('Filter by this key'))
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).getAll('f')).toEqual(['dim:key:k2']))
    expect(screen.getAllByTestId('stream-chip')).toHaveLength(1)
  })
})

const windowState = () => timeWindowStore.state

describe('StreamTimeline review fixes', () => {
  it('a jump to an event outside a live view moves the window there (select does not restore the old view)', async () => {
    timeWindowStore.setState(() => ({ live: true, from: null, to: null, spanMs: 3_600_000 }))
    const far = { ...ev(9, Date.now() - 5 * 3_600_000) }
    eventsSpy.mockImplementation(async (_q, _f, _t, opts) => (opts.find ? { events: [far], cursor: null, hasMore: false }
      : { events: [], cursor: null, hasMore: false }))
    const router = mount('/?src=topics:orders')
    const input = await screen.findByRole('textbox', { name: 'Find' })
    fireEvent.change(input, { target: { value: 'k9' } })
    fireEvent.keyDown(input, { key: 'Enter' })
    fireEvent.click(await screen.findByTestId('stream-find-result'))
    await waitFor(() => expect(sel(router)).toBe('orders:0:9'))
    const w = windowState()
    const t = Date.parse(far.timestamp)
    expect(w.live).toBe(false)
    expect(w.from!).toBeLessThanOrEqual(t)
    expect(w.to!).toBeGreaterThan(t)
  })

  it('a drag asks the summary once, after the view settles', async () => {
    const summarySpy = vi.spyOn(cassettesApi, 'getTopicSummary').mockResolvedValue({ totalRecords: 3, from: null, to: null, dimensions: {} })
    mount('/?src=topics:orders', ctx => <DatasetSummaryPanel kind="topic" topic="orders" {...ctx} />)
    await waitFor(() => expect(summarySpy).toHaveBeenCalledTimes(1))
    const canvas = screen.getByTestId('stream-canvas')
    fireEvent.pointerDown(canvas, { button: 0, clientX: 40, clientY: 40, pointerId: 1 })
    for (let x = 36; x >= 0; x -= 4) fireEvent.pointerMove(canvas, { clientX: x, clientY: 40, pointerId: 1 })
    fireEvent.pointerUp(canvas, { clientX: 0, clientY: 40, pointerId: 1 })
    expect(windowState().to).toBeGreaterThan(T1)   // the drag moved the view
    await waitFor(() => expect(summarySpy).toHaveBeenCalledTimes(2))
    await new Promise(r => setTimeout(r, 400))
    expect(summarySpy).toHaveBeenCalledTimes(2)
  })

  it('stepping through one entity reuses the trace fetch', async () => {
    const entity = { type: 'order', id: '1' }
    const withEntity = EVENTS.map(e => ({ ...e, entity }))
    eventsSpy.mockImplementation(async () => ({ events: withEntity, cursor: null, hasMore: false }))
    const router = mount('/?src=topics:orders&sel=orders:0:1')
    await waitFor(() => expect(screen.getByTestId('stream-tab-trace').textContent).toBe('Trace (3)'))
    fireEvent.click(screen.getByTestId('stream-tab-trace'))
    await screen.findAllByTestId('stream-trace-step')
    const traceCalls = () => eventsSpy.mock.calls.filter(c => (c[0] as { source: { kind: string } }).source.kind === 'entity').length
    expect(traceCalls()).toBe(1)
    fireEvent.keyDown(window, { key: 'ArrowRight' })
    await waitFor(() => expect(sel(router)).toBe('orders:0:2'))
    fireEvent.keyDown(window, { key: 'ArrowRight' })
    await waitFor(() => expect(sel(router)).toBe('orders:0:3'))
    expect(traceCalls()).toBe(1)
    expect(TRACE_RADIUS_MS).toBeGreaterThan(3_600_000)
  })

  it('picks a topic and opens a Find result from the keyboard', async () => {
    vi.spyOn(topicsApi, 'list').mockResolvedValue([
      { topic: 'orders', mode: 'general', paused: false }, { topic: 'payments', mode: 'general', paused: false },
    ] as unknown as Awaited<ReturnType<typeof topicsApi.list>>)
    const router = mount('/?src=topics:orders')
    fireEvent.click(await screen.findByTestId('stream-source'))
    const first = await screen.findByRole('button', { name: /orders/ , pressed: true })
    first.focus()
    fireEvent.keyDown(first, { key: 'ArrowDown' })
    const second = document.activeElement as HTMLElement
    expect(second.tagName).toBe('BUTTON')
    expect(second.textContent).toContain('payments')
    fireEvent.click(second)   // Enter / Space on a native button
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('src')).toBe('topics:orders,payments'))

    const input = screen.getByRole('textbox', { name: 'Find' })
    fireEvent.change(input, { target: { value: 'k3' } })
    fireEvent.keyDown(input, { key: 'Enter' })
    await screen.findByTestId('stream-find-result')
    input.focus()
    fireEvent.keyDown(input, { key: 'ArrowDown' })
    expect(document.activeElement).toBe(screen.getByTestId('stream-find-result'))
    fireEvent.click(document.activeElement!)
    await waitFor(() => expect(sel(router)).toBe('orders:0:3'))
  })

  it('opens a ?sel= event that is not loaded, and closes the panel when back navigation names an unknown one', async () => {
    vi.spyOn(streamTimelineApi, 'density').mockResolvedValue({ ...DENSITY, lanes: [{ ...DENSITY.lanes[0], total: 5000,
      buckets: [{ t: T0 + 600_000, count: 5000, byColour: {} }] }] })
    vi.spyOn(cassettesApi, 'getTopicRecords').mockImplementation(async (_t, params) => ({
      data: params?.offset_from === 2 ? [{ topic: 'orders', partition: 0, offset: 2, timestamp: EVENTS[1].timestamp }] : [],
      hasMore: false,
    }) as unknown as Awaited<ReturnType<typeof cassettesApi.getTopicRecords>>)
    const router = mount('/?src=topics:orders&sel=orders:0:2')
    await screen.findByTestId('stream-side-panel')
    expect(screen.getByTestId('stream-side-panel').textContent).toContain('orders · p0 · 2')
    act(() => { router.history.replace('/?src=topics:orders&sel=orders:0:99') })
    await waitFor(() => expect(screen.queryByTestId('stream-side-panel')).toBeNull())
  })

  it('moves focus into the overlay panel and back when it closes', async () => {
    vi.stubGlobal('matchMedia', (q: string) => ({ matches: q.includes('max-width: 1000px'), media: q,
      addEventListener() {}, removeEventListener() {} }))
    const router = mount('/?src=topics:orders')
    const fitButton = await screen.findByTestId('stream-fit')
    fitButton.focus()
    act(() => { router.history.replace('/?src=topics:orders&sel=orders:0:2') })
    const panel = await screen.findByTestId('stream-side-panel')
    await waitFor(() => expect(document.activeElement).toBe(panel))
    fireEvent.keyDown(window, { key: 'Escape' })
    await waitFor(() => expect(screen.queryByTestId('stream-side-panel')).toBeNull())
    expect(document.activeElement).toBe(fitButton)
  })

  it('Live keeps a span outside the metrics limits', async () => {
    setWindow(T1 - 10_000, T1, URL_SPAN_BOUNDS)
    mount('/?src=topics:orders')
    fireEvent.click(await screen.findByTestId('time-window-live'))
    expect(windowState()).toMatchObject({ live: true, spanMs: 10_000 })
  })

  it('says when Fit failed because recordings are unavailable, and clears it when the view changes', async () => {
    vi.spyOn(cassettesApi, 'getTopicSummary').mockRejectedValue(new Error('HTTP 503 Service Unavailable: '))
    mount('/?src=topics:orders')
    fireEvent.click(await screen.findByTestId('stream-fit'))
    await screen.findByText(/unavailable right now/)
    act(() => { setWindow(T0 - 60_000, T1, URL_SPAN_BOUNDS) })
    await waitFor(() => expect(screen.queryByText(/unavailable right now/)).toBeNull())
  })

  it('offers no key chip for an empty key', async () => {
    eventsSpy.mockImplementation(async () => ({ events: EVENTS.map(e => (e.offset === 2 ? { ...e, key: '' } : e)), cursor: null, hasMore: false }))
    mount('/?src=topics:orders&sel=orders:0:2')
    await screen.findByText(/key is empty/)
    expect(screen.queryByText('Filter by this key')).toBeNull()
  })
})
