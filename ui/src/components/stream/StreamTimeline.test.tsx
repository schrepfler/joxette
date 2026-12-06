// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { FC } from 'react'
import { RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter } from '@tanstack/react-router'
import { streamTimelineApi, type DensityResponse, type StreamEvent } from '../../api/streamTimeline'
import { cassettesApi, topicsApi } from '../../api/client'
import { DEFAULT_SPAN_MS, setWindow, timeWindowStore, URL_SPAN_BOUNDS } from '../../stores/timeWindow'
import { FakeEventSource } from '../../test/fakeEventSource'
import { StreamTimeline } from './StreamTimeline'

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

let eventsSpy: ReturnType<typeof vi.spyOn>

function mount(path: string) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const Page = () => (
    <QueryClientProvider client={qc}>
      <StreamTimeline initialSource={null} defaultLanesBy="topic" />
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
  vi.spyOn(streamTimelineApi, 'eventValue').mockResolvedValue(null)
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
