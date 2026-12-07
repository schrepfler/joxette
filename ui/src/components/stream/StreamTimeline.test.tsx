// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { FC, ReactNode } from 'react'
import { RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter } from '@tanstack/react-router'
import { NotFoundError, queryParams, streamTimelineApi, StreamUnavailableError, type DensityResponse, type StreamEvent, type StreamSource } from '../../api/streamTimeline'
import { cassettesApi, entitiesApi, topicsApi } from '../../api/client'
import { DEFAULT_SPAN_MS, setWindow, timeWindowStore, URL_SPAN_BOUNDS } from '../../stores/timeWindow'
import { FakeEventSource } from '../../test/fakeEventSource'
import { StreamTimeline, type SummaryContext } from './StreamTimeline'
import { DatasetSummaryPanel } from '../DatasetSummaryPanel'
import { TRACE_RADIUS_MS } from './streamView'
import { AXIS_H, chooseStreamStep } from './streamLayout'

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
let densitySpy: MockInstance<typeof streamTimelineApi.density>
let recordSpy: MockInstance<typeof streamTimelineApi.eventRecord>
let fieldsSpy: MockInstance<typeof streamTimelineApi.fields>
let headerKeysSpy: MockInstance<typeof streamTimelineApi.headerKeys>
/** jsdom lays nothing out: give elements a width, as a browser would before the first paint. */
const STAGE_W = 1200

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

function mountLocked(source: StreamSource) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const Page = () => (
    <QueryClientProvider client={qc}>
      <StreamTimeline initialSource={source} lockSource defaultLanesBy="topic" />
    </QueryClientProvider>
  )
  const root = createRootRoute()
  const index = createRoute({ getParentRoute: () => root, path: '/', component: Page })
  const router = createRouter({ routeTree: root.addChildren([index]), history: createMemoryHistory({ initialEntries: ['/'] }) })
  render(<Provider router={router} />)
  return router
}

// Panel 0's selection: `p0.sel` once written; a legacy `sel` mount URL stays as it is until the first write.
const sel = (router: ReturnType<typeof mount>) => {
  const q = new URLSearchParams(router.history.location.search)
  return q.get('p0.sel') ?? q.get('sel')
}
/** Types `text` into a combobox (Lanes, Colour, an entity type) and commits it with Enter. */
/** A picker's search box; a chosen value shows as a pill, which is clicked first to swap the box in. */
const pickerBox = (name: string, root: { getByRole: typeof screen.getByRole; queryByRole: typeof screen.queryByRole } = screen) => {
  if (!root.queryByRole('combobox', { name })) fireEvent.click(root.getByRole('button', { name: new RegExp(`^${name}: `) }))
  return root.getByRole('combobox', { name }) as HTMLInputElement
}
const pickerPill = (name: string) => screen.getByRole('button', { name: new RegExp(`^${name}: `) }).textContent
const commitText = (box: HTMLElement, text: string) => {
  fireEvent.focus(box)
  fireEvent.change(box, { target: { value: text } })
  fireEvent.keyDown(box, { key: 'Enter' })
}
/** The options a combobox lists once focused (each option's text). */
const optionsOf = (box: HTMLElement) => {
  fireEvent.focus(box)
  return within(screen.getByRole('listbox', { name: `${box.getAttribute('aria-label')} suggestions` }))
    .getAllByRole('option').map(o => o.textContent ?? '')
}

beforeEach(() => {
  vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() {} })
  vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockReturnValue(STAGE_W)
  vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(null)
  FakeEventSource.install()
  densitySpy = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(DENSITY)
  eventsSpy = vi.spyOn(streamTimelineApi, 'events').mockImplementation(async (_q, _f, _t, opts) =>
    (opts.find ? { events: [EVENTS[2]], cursor: null, hasMore: false } : { events: EVENTS, cursor: null, hasMore: false }))
  recordSpy = vi.spyOn(streamTimelineApi, 'eventRecord').mockResolvedValue(null)
  vi.spyOn(topicsApi, 'list').mockResolvedValue([])
  fieldsSpy = vi.spyOn(streamTimelineApi, 'fields').mockResolvedValue({ paths: [], entityTypes: [], messageTypes: false, sampled: 0 })
  headerKeysSpy = vi.spyOn(streamTimelineApi, 'headerKeys').mockResolvedValue({ keys: [], sampled: 0 })
  localStorage.clear()
  setWindow(T0, T1, URL_SPAN_BOUNDS)
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  timeWindowStore.setState(() => ({ live: true, from: null, to: null, spanMs: DEFAULT_SPAN_MS }))
})

describe('StreamTimeline', () => {
  describe('automatic Fit on a locked source', () => {
    const OLD_FROM = Date.UTC(2025, 10, 1)
    const OLD_TO = Date.UTC(2025, 10, 2)
    const entity: StreamSource = { kind: 'entity', type: 'fixture', id: '13375496' }
    const EMPTY: DensityResponse = { ...DENSITY, lanes: [] }
    const summary = () => vi.spyOn(streamTimelineApi, 'range').mockResolvedValue(
      { from: new Date(OLD_FROM).toISOString(), to: new Date(OLD_TO).toISOString() })

    it.each<[string, StreamSource]>([
      ['an entity', entity],
      ['an entity type', { kind: 'entityType', type: 'fixture' }],
    ])('moves an empty first load of %s onto the recorded range', async (_, source) => {
      const sum = summary()
      // Nothing in the opening window; the old range has events.
      densitySpy.mockImplementation(async (_q, from) => (from >= Date.UTC(2026, 0, 1) ? EMPTY : DENSITY))
      eventsSpy.mockImplementation(async (_q, from) => ({ events: from >= Date.UTC(2026, 0, 1) ? [] : EVENTS, cursor: null, hasMore: false }))
      mountLocked(source)
      await waitFor(() => expect(sum).toHaveBeenCalledWith(source))
      // Chunk-aligned requests inside the fitted range, not only the opening window.
      await waitFor(() => expect(densitySpy.mock.calls.some(c => c[1] >= OLD_FROM - 86_400_000 && c[1] <= OLD_TO)).toBe(true))
      await waitFor(() => expect(screen.queryByText(/No events in this range/)).toBeNull())
    })

    it('does not fit when the first load has events', async () => {
      const sum = summary()
      mountLocked(entity)
      await waitFor(() => expect(densitySpy).toHaveBeenCalled())
      await new Promise(r => setTimeout(r, 50))
      expect(screen.queryByText(/No events in this range/)).toBeNull()
      expect(sum).not.toHaveBeenCalled()
    })

    it('fits once only: a later empty window does not fit again', async () => {
      // No recorded range: the first empty load tries Fit, nothing moves, the empty message stays.
      const sum = vi.spyOn(streamTimelineApi, 'range').mockResolvedValue({ from: null, to: null })
      densitySpy.mockResolvedValue(EMPTY)
      eventsSpy.mockResolvedValue({ events: [], cursor: null, hasMore: false })
      mountLocked(entity)
      await waitFor(() => expect(sum).toHaveBeenCalledTimes(1))
      await waitFor(() => expect(screen.getByText(/No events in this range/)).toBeTruthy())
      expect(screen.queryByRole('alert')).toBeNull()
      act(() => setWindow(T0 - 7_200_000, T0 - 3_600_000, URL_SPAN_BOUNDS))
      await waitFor(() => expect(densitySpy.mock.calls.at(-1)![1]).toBeLessThan(T0 - 3_600_000))
      await new Promise(r => setTimeout(r, 100))
      expect(screen.getByText(/No events in this range/)).toBeTruthy()
      expect(sum).toHaveBeenCalledTimes(1)
    })
  })

  it('a first visit lanes by topic and colours by message type, and a lanes change is remembered per source', async () => {
    fieldsSpy.mockResolvedValue({ paths: [], entityTypes: ['order'], messageTypes: true, sampled: 1 })
    mount('/?src=topics:orders')
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0]).toMatchObject({ lanesBy: 'topic', colourBy: 'messageType' }))
    commitText(pickerBox('Lanes'), 'partition')
    expect(JSON.parse(localStorage.getItem('joxette.timeline.grouping.orders')!)).toEqual({ lanesBy: 'partition', colourBy: 'messageType' })
  })

  it('a first visit without message types colours by the first routed entity type', async () => {
    fieldsSpy.mockResolvedValue({ paths: [], entityTypes: ['order', 'customer'], messageTypes: false, sampled: 1 })
    mount('/?src=topics:orders')
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0]).toMatchObject({ lanesBy: 'topic', colourBy: 'entity:order' }))
  })

  it('an explicit lanes= wins over the remembered grouping', async () => {
    localStorage.setItem('joxette.timeline.grouping.orders', '{"lanesBy":"messageType","colourBy":null}')
    mount('/?src=topics:orders&lanes=partition')
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0].lanesBy).toBe('partition'))
  })

  it('uses the remembered grouping without waiting for /fields, and remembers a colour change', async () => {
    fieldsSpy.mockReturnValue(new Promise(() => {}))
    localStorage.setItem('joxette.timeline.grouping.orders', '{"lanesBy":"messageType","colourBy":"partition"}')
    mount('/?src=topics:orders')
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0]).toMatchObject({ lanesBy: 'messageType', colourBy: 'partition' }))
    commitText(pickerBox('Colour'), 'topic')
    expect(JSON.parse(localStorage.getItem('joxette.timeline.grouping.orders')!)).toEqual({ lanesBy: 'messageType', colourBy: 'topic' })
  })

  it('waits for /fields before the first density request on a first visit', async () => {
    let answer: (f: Awaited<ReturnType<typeof streamTimelineApi.fields>>) => void = () => {}
    fieldsSpy.mockReturnValue(new Promise(r => { answer = r }))
    mount('/?src=topics:orders')
    await screen.findByText('Choosing lanes…')
    expect(densitySpy).not.toHaveBeenCalled()
    expect(screen.queryByText(/No events in this range/)).toBeNull()
    await act(async () => answer({ paths: [], entityTypes: [], messageTypes: true, sampled: 1 }))
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0]).toMatchObject({ lanesBy: 'topic', colourBy: 'messageType' }))
  })

  it('falls back to topic lanes and no colour when /fields fails on a first visit', async () => {
    fieldsSpy.mockRejectedValue(new Error('503 Service Unavailable'))
    mount('/?src=topics:orders')
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0]).toMatchObject({ lanesBy: 'topic', colourBy: null }))
  })

  it('a source change uses the new source\'s remembered grouping, and going back uses the first one\'s', async () => {
    vi.spyOn(topicsApi, 'list').mockResolvedValue([
      { topic: 'orders', mode: 'general', paused: false }, { topic: 'payments', mode: 'general', paused: false },
    ] as unknown as Awaited<ReturnType<typeof topicsApi.list>>)
    localStorage.setItem('joxette.timeline.grouping.orders,payments', '{"lanesBy":"messageType","colourBy":"partition"}')
    mount('/?src=topics:orders')
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0].lanesBy).toBe('topic'))
    commitText(pickerBox('Lanes'), 'topic')
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0].lanesBy).toBe('topic'))

    fireEvent.click(screen.getByTestId('stream-source'))
    fireEvent.click(await screen.findByRole('button', { name: /payments/ }))
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0]).toMatchObject({
      source: { kind: 'topics', topics: ['orders', 'payments'] }, lanesBy: 'messageType', colourBy: 'partition' }))

    // Back to the first source: its density is still cached, so the pickers show the grouping.
    fireEvent.click(screen.getByRole('button', { name: /payments/ }))
    await waitFor(() => expect(screen.getByTestId('stream-source').textContent).toBe('1 topic'))
    expect(pickerPill('Lanes')).toBe('Topic')
    expect(screen.queryByRole('button', { name: /^Colour: / })).toBeNull()   // None is no pill
  })

  it('offers the routed entity types as lanes and colour options', async () => {
    fieldsSpy.mockResolvedValue({ paths: [], entityTypes: ['order', 'customer'], messageTypes: false, sampled: 1 })
    mount('/?src=topics:orders&lanes=topic')
    const lanes = await waitFor(() => pickerBox('Lanes'))
    await waitFor(() => expect(optionsOf(lanes)).toContain('Entity · customer'))
    expect(optionsOf(pickerBox('Colour'))).toContain('Entity · order')
    commitText(lanes, 'entity:customer')
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0].lanesBy).toBe('entity:customer'))
  })

  it('the Lanes box lists the source\'s header keys and a picked key becomes the lanes', async () => {
    headerKeysSpy.mockResolvedValue({ keys: [{ key: 'status-code', present: 0.98, distinct: 3, sampleValues: ['200'] }], sampled: 10 })
    mount('/?src=topics:orders&lanes=topic')
    const lanes = await waitFor(() => pickerBox('Lanes'))
    fireEvent.focus(lanes)
    fireEvent.mouseDown(await screen.findByRole('option', { name: /status-code/ }))
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0].lanesBy).toBe('header:status-code'))
    expect(headerKeysSpy).toHaveBeenCalledWith({ kind: 'topics', topics: ['orders'] }, expect.any(Number), expect.any(Number),
      { limit: 20 }, expect.anything())
  })

  it('notes the events in the loaded range that have no entity of the lanes type', async () => {
    // Summed over the loaded chunks: only the first one to be fetched reports any.
    densitySpy.mockResolvedValueOnce({ ...DENSITY, unattributed: 1234 }).mockResolvedValue({ ...DENSITY, unattributed: 0 })
    mount('/?src=topics:orders&lanes=entity:order')
    expect((await screen.findByTestId('stream-unattributed')).textContent).toBe('1.2K events in the loaded range have no order')
  })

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
    await waitFor(() => expect(sel(router)).toBeNull())   // the ?sel= write follows once stepping settles (I1)
  })

  it('m1: back navigation drops a pending ?sel= write instead of landing it on the restored entry', async () => {
    const router = mount('/?src=topics:orders&sel=orders:0:2')
    await screen.findByTestId('stream-side-panel')
    act(() => router.history.push('/?src=topics:orders&sel=orders:0:2&x=1'))
    fireEvent.keyDown(window, { key: 'ArrowRight' })   // pending write of orders:0:3
    act(() => router.history.back())
    await waitFor(() => expect(router.history.location.search).not.toContain('x=1'))
    vi.useFakeTimers()
    try { await act(async () => { await vi.advanceTimersByTimeAsync(1000) }) } finally { vi.useRealTimers() }
    expect(sel(router)).toBe('orders:0:2')
  })

  it('m1: unmounting flushes a pending ?sel= write', async () => {
    const router = mount('/?src=topics:orders&sel=orders:0:2')
    await screen.findByTestId('stream-side-panel')
    fireEvent.keyDown(window, { key: 'ArrowRight' })
    expect(sel(router)).toBe('orders:0:2')
    cleanup()
    expect(sel(router)).toBe('orders:0:3')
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
    vi.spyOn(streamTimelineApi, 'range').mockRejectedValue(new NotFoundError('HTTP 404: gone'))
    mount('/?src=topics:orders')
    fireEvent.click(await screen.findByTestId('stream-fit'))
    await screen.findByText('No recorded range to fit')
  })

  it('shows one alert: a data error wins over a Fit error', async () => {
    densitySpy.mockRejectedValue(new Error('density boom'))
    eventsSpy.mockRejectedValue(new Error('density boom'))
    const range = vi.spyOn(streamTimelineApi, 'range').mockRejectedValue(new NotFoundError('HTTP 404: gone'))
    mount('/?src=topics:orders&lanes=topic')
    await waitFor(() => expect(screen.getByRole('alert').textContent).toContain('density boom'))
    fireEvent.click(screen.getByTestId('stream-fit'))
    await waitFor(() => expect(range).toHaveBeenCalled())
    await act(async () => { await new Promise(r => setTimeout(r, 20)) })
    expect(screen.getAllByRole('alert')).toHaveLength(1)
    expect(screen.getByRole('alert').textContent).toContain('density boom')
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
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).getAll('p0.f')).toEqual(['dim:key:k2']))
    expect(screen.getAllByTestId('stream-chip')).toHaveLength(1)
  })

  it('shows a chip as expression and value, and edits the value in place', async () => {
    const router = mount('/?src=topics:orders&f=dim:json:$.status:PAID&f=hide:partition:3')
    const fs = () => new URLSearchParams(router.history.location.search).getAll('p0.f')
    const [json, part] = await screen.findAllByTestId('stream-chip')
    expect(json.querySelector('[data-testid=stream-chip-key]')!.textContent).toBe('json:$.status')
    expect(json.querySelector('[data-testid=stream-chip-value]')!.textContent).toBe('PAID')

    fireEvent.click(screen.getByRole('button', { name: 'Change value of json:$.status filter, now PAID' }))
    let input = screen.getByRole('combobox', { name: 'New value for json:$.status filter' })
    fireEvent.change(input, { target: { value: 'OPEN' } })
    fireEvent.keyDown(input, { key: 'Enter' })
    await waitFor(() => expect(fs()).toEqual(['dim:json:$.status:OPEN', 'hide:partition:3']))

    // Escape cancels; a non-integer partition is refused on Enter and dropped on blur.
    fireEvent.click(screen.getByRole('button', { name: 'Change value of partition filter, now 3' }))
    input = screen.getByRole('combobox', { name: 'New value for partition filter' })
    fireEvent.change(input, { target: { value: '7' } })
    fireEvent.keyDown(input, { key: 'Escape' })
    expect(screen.queryByRole('combobox', { name: 'New value for partition filter' })).toBeNull()
    fireEvent.click(within(part).getByTestId('stream-chip-value'))
    input = screen.getByRole('combobox', { name: 'New value for partition filter' })
    fireEvent.change(input, { target: { value: 'x' } })
    fireEvent.keyDown(input, { key: 'Enter' })
    expect(input.getAttribute('aria-invalid')).toBe('true')
    fireEvent.blur(input)
    expect(fs()).toEqual(['dim:json:$.status:OPEN', 'hide:partition:3'])
  })

  it('suggests values for a chip being edited and applies the picked one', async () => {
    const valuesSpy = vi.spyOn(streamTimelineApi, 'values').mockResolvedValue([{ value: 'OPEN', count: 4 }])
    const router = mount('/?src=topics:orders&lanes=topic&f=dim:json:$.status:PAID')
    fireEvent.click(await screen.findByRole('button', { name: 'Change value of json:$.status filter, now PAID' }))
    const input = screen.getByRole('combobox', { name: 'New value for json:$.status filter' })
    fireEvent.change(input, { target: { value: 'O' } })
    const option = await screen.findByRole('option', { name: /OPEN/ })
    expect(valuesSpy).toHaveBeenLastCalledWith({ kind: 'topics', topics: ['orders'] }, [], 'json:$.status', T0, T1,
      { prefix: 'O', limit: 20 }, expect.any(AbortSignal))
    fireEvent.mouseDown(option)
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).getAll('p0.f')).toEqual(['dim:json:$.status:OPEN']))
  })

  it('two panels on different sources with the same chip key get their own value suggestions', async () => {
    vi.spyOn(streamTimelineApi, 'values').mockImplementation(async source =>
      [{ value: source.kind === 'topics' && source.topics[0] === 'orders' ? 'OPEN' : 'VOID', count: 1 }])
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const Page = () => (
      <QueryClientProvider client={qc}>
        <StreamTimeline initialSource={null} defaultLanesBy="topic" panel={0} />
        <StreamTimeline initialSource={null} defaultLanesBy="topic" panel={1} />
      </QueryClientProvider>
    )
    const root = createRootRoute()
    const index = createRoute({ getParentRoute: () => root, path: '/', component: Page })
    const router = createRouter({ routeTree: root.addChildren([index]), history: createMemoryHistory({
      initialEntries: ['/?p0.src=topics:orders&p0.lanes=topic&p0.f=dim:json:$.status:PAID'
        + '&p1.src=topics:payments&p1.lanes=topic&p1.f=dim:json:$.status:PAID'] }) })
    render(<Provider router={router} />)
    const name = 'Change value of json:$.status filter, now PAID'
    await waitFor(() => expect(screen.getAllByRole('button', { name })).toHaveLength(2))
    const [p0, p1] = screen.getAllByTestId('stream-timeline')
    fireEvent.click(within(p0).getByRole('button', { name }))
    expect(await within(p0).findByRole('option', { name: /OPEN/ })).toBeTruthy()
    fireEvent.keyDown(within(p0).getByRole('combobox', { name: 'New value for json:$.status filter' }), { key: 'Escape' })
    fireEvent.keyDown(within(p0).getByRole('combobox', { name: 'New value for json:$.status filter' }), { key: 'Escape' })
    fireEvent.click(within(p1).getByRole('button', { name }))
    expect(await within(p1).findByRole('option', { name: /VOID/ })).toBeTruthy()
    expect(within(p1).queryByRole('option', { name: /OPEN/ })).toBeNull()
  })

  it('merges a chip edited into a duplicate of another', async () => {
    const router = mount('/?src=topics:orders&f=dim:key:a&f=dim:key:b')
    fireEvent.click(await screen.findByRole('button', { name: 'Change value of key filter, now b' }))
    const input = screen.getByRole('combobox', { name: 'New value for key filter' })
    fireEvent.change(input, { target: { value: 'a' } })
    fireEvent.blur(input)
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).getAll('p0.f')).toEqual(['dim:key:a']))
  })
})

const windowState = () => timeWindowStore.state

describe('StreamTimeline review fixes', () => {
  it('a jump to an event outside a live view moves the window there (select does not restore the old view)', async () => {
    timeWindowStore.setState(() => ({ live: true, from: null, to: null, spanMs: 3_600_000 }))
    const far = { ...ev(9, Date.now() - 5 * 3_600_000) }
    eventsSpy.mockImplementation(async (_q, _f, _t, opts) => (opts.find ? { events: [far], cursor: null, hasMore: false }
      : { events: [], cursor: null, hasMore: false }))
    const router = mount('/?src=topics:orders&lanes=topic')   // Find waits for a known grouping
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
    const router = mount('/?src=topics:orders&lanes=topic')
    fireEvent.click(await screen.findByTestId('stream-source'))
    const first = await screen.findByRole('button', { name: /orders/ , pressed: true })
    first.focus()
    fireEvent.keyDown(first, { key: 'ArrowDown' })
    const second = document.activeElement as HTMLElement
    expect(second.tagName).toBe('BUTTON')
    expect(second.textContent).toContain('payments')
    fireEvent.click(second)   // Enter / Space on a native button
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('p0.src')).toBe('topics:orders,payments'))
    // A new source drops the lanes; Find waits for the new source's grouping.
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0].source).toEqual({ kind: 'topics', topics: ['orders', 'payments'] }))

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
    vi.spyOn(streamTimelineApi, 'range').mockRejectedValue(new StreamUnavailableError('timed out'))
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

describe('StreamTimeline final-review fixes', () => {
  const MANY = Array.from({ length: 40 }, (_, i) => ev(i + 1, T0 + 60_000 + i * 60_000))

  it('#24: asks for density only once the stage is measured, at the measured step', async () => {
    mount('/?src=topics:orders')
    await waitFor(() => expect(densitySpy).toHaveBeenCalled())
    const steps = new Set(densitySpy.mock.calls.map(c => c[3]))
    expect([...steps]).toEqual([chooseStreamStep(T1 - T0, STAGE_W)])
  })

  it('#24: a stage with no width asks for nothing', async () => {
    vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockReturnValue(0)
    // Fake clock from before the mount (it still ticks, so findBy works), then advanced past every debounce and query tick.
    vi.useFakeTimers({ shouldAdvanceTime: true })
    try {
      mount('/?src=topics:orders')
      await screen.findByTestId('stream-canvas')
      await act(async () => { await vi.advanceTimersByTimeAsync(2000) })
    } finally { vi.useRealTimers() }
    expect(densitySpy).not.toHaveBeenCalled()
    expect(eventsSpy).not.toHaveBeenCalled()
  })

  it('I1 + I5: 30 rapid steps write ?sel= and fetch the record only once they settle', async () => {
    eventsSpy.mockImplementation(async () => ({ events: MANY, cursor: null, hasMore: false }))
    vi.spyOn(streamTimelineApi, 'density').mockResolvedValue({ ...DENSITY, lanes: [{ ...DENSITY.lanes[0], total: MANY.length,
      buckets: MANY.map(e => ({ t: Date.parse(e.timestamp), count: 1, byColour: {} })) }] })
    const router = mount('/?src=topics:orders&sel=orders:0:1')
    await screen.findByTestId('stream-side-panel')
    await waitFor(() => expect(recordSpy).toHaveBeenCalledTimes(1))
    const replace = vi.spyOn(router.history, 'replace')
    const recordsBefore = recordSpy.mock.calls.length
    for (let i = 0; i < 30; i++) fireEvent.keyDown(window, { key: 'ArrowRight' })
    // The panel follows at once, before any write.
    expect(screen.getByTestId('stream-side-panel').textContent).toContain('orders · p0 · 31')
    await waitFor(() => expect(sel(router)).toBe('orders:0:31'))
    await waitFor(() => expect(recordSpy.mock.calls.length).toBeGreaterThan(recordsBefore))
    const selWrites = replace.mock.calls.filter(c => String(c[0]).includes('sel=')).length
    expect(selWrites).toBeGreaterThanOrEqual(1)
    expect(selWrites).toBeLessThanOrEqual(2)
    const steps = recordSpy.mock.calls.length - recordsBefore
    expect(steps).toBeGreaterThanOrEqual(1)
    expect(steps).toBeLessThanOrEqual(2)
    expect(recordSpy.mock.calls.at(-1)![0].offset).toBe(31)
    expect(recordSpy.mock.calls.at(-1)![2]).toBeInstanceOf(AbortSignal)
  })

  it('P2: 30 rapid steps across entities fetch the trace only once they settle, for the final event', async () => {
    const many = MANY.map(e => ({ ...e, entity: { type: 'fixture', id: `e${e.offset}` } }))
    const isTrace = (q: unknown) => (q as { source: { kind: string } }).source.kind === 'entity'
    eventsSpy.mockImplementation(async (q) => (isTrace(q)
      ? { events: many.filter(e => e.entity.id === (q as { source: { id: string } }).source.id), cursor: null, hasMore: false }
      : { events: many, cursor: null, hasMore: false }))
    vi.spyOn(streamTimelineApi, 'density').mockResolvedValue({ ...DENSITY, lanes: [{ ...DENSITY.lanes[0], total: many.length,
      buckets: many.map(e => ({ t: Date.parse(e.timestamp), count: 1, byColour: {} })) }] })
    const router = mount('/?src=topics:orders&sel=orders:0:1')
    await waitFor(() => expect(screen.getByTestId('stream-tab-trace').textContent).toBe('Trace (1)'))
    const traceCalls = () => eventsSpy.mock.calls.filter(c => isTrace(c[0]))
    const before = traceCalls().length
    for (let i = 0; i < 30; i++) fireEvent.keyDown(window, { key: 'ArrowRight' })
    await waitFor(() => expect(sel(router)).toBe('orders:0:31'))
    await waitFor(() => expect(traceCalls().length).toBeGreaterThan(before))
    await waitFor(() => expect(screen.getByTestId('stream-tab-trace').textContent).toBe('Trace (1)'))
    const steps = traceCalls().slice(before)
    expect(steps.length).toBeGreaterThanOrEqual(1)
    expect(steps.length).toBeLessThanOrEqual(2)
    expect((steps.at(-1)![0] as { source: { id: string } }).source.id).toBe('e31')
    expect(steps.at(-1)![4]).toBeInstanceOf(AbortSignal)
  })

  it('P6: lanes keep their automatic order when the window changes; a new lane dimension starts it again', async () => {
    const lane = (name: string, n: number, t: number) => ({ lane: name, total: n, pinned: false, buckets: [{ t, count: n, byColour: {} }] })
    densitySpy.mockImplementation(async (_q, from) => ({ ...DENSITY,
      lanes: from < T0 ? [lane('a', 5, T0 - 1_000), lane('b', 1, T0 - 1_000)] : [lane('b', 9, T0 + 60_000), lane('a', 1, T0 + 60_000), lane('c', 3, T0 + 60_000)] }))
    eventsSpy.mockImplementation(async () => ({ events: [], cursor: null, hasMore: false }))
    setWindow(T0 - 3_600_000, T0, URL_SPAN_BOUNDS)
    const router = mount('/?src=topics:orders&lanes=topic')
    const order = () => screen.queryAllByTestId(/^stream-lane-/).map(el => el.getAttribute('data-testid')!.slice('stream-lane-'.length))
    await waitFor(() => expect(order()).toEqual(['a', 'b']))
    await waitFor(() => expect(document.querySelector('.sv-footer')!.textContent).toContain('in view · events'))   // loaded
    act(() => setWindow(T0, T1, URL_SPAN_BOUNDS))
    await waitFor(() => expect(order()).toEqual(['a', 'b', 'c']))   // b now has more, but keeps its place; c is new
    act(() => router.history.push('/?src=topics:orders&lanes=partition'))
    await waitFor(() => expect(order()).toEqual(['b', 'a', 'c']))   // reset: by count in view (b 1 + 9, a 5 + 1, c 3)
  })

  it('window changes never write ord to the URL', async () => {
    const lane = (name: string, n: number) => ({ lane: name, total: n, pinned: false, buckets: [{ t: T0 + 1_000, count: n, byColour: {} }] })
    densitySpy.mockImplementation(async () => ({ ...DENSITY, lanes: [lane('a', 5), lane('b', 9), lane('c', 3)] }))
    eventsSpy.mockImplementation(async () => ({ events: [], cursor: null, hasMore: false }))
    setWindow(T0 - 3_600_000, T0, URL_SPAN_BOUNDS)
    const router = mount('/?src=topics:orders&lanes=topic')
    await waitFor(() => expect(screen.queryAllByTestId(/^stream-lane-/).length).toBe(3))
    act(() => setWindow(T0, T1, URL_SPAN_BOUNDS))
    await waitFor(() => expect(densitySpy.mock.calls.length).toBeGreaterThan(1))
    expect(router.history.location.search).not.toMatch(/[?&](?:[^=&]*\.)?ord=/)
  })

  it('I3: a dim chip the client cannot judge says so and switches to hide in one click', async () => {
    const router = mount('/?src=topics:orders&f=dim:header:__TypeId__:Order')
    await waitFor(() => expect(eventsSpy).toHaveBeenCalled())
    const chip = await screen.findByTestId('stream-chip')
    await waitFor(() => expect(chip.getAttribute('data-dim-support')).toBe('never'))
    expect(screen.getByTestId('stream-chip-note').textContent).toBe("can't dim")
    fireEvent.click(screen.getByRole('button', { name: /Use hide for header:__TypeId__/ }))
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).getAll('p0.f')).toEqual(['hide:header:__TypeId__:Order']))
    expect(screen.queryByTestId('stream-chip-note')).toBeNull()
  })

  it('a dim chip the server judged needs no note, and fades the events the server says miss it', async () => {
    const cut = `{"status":"PAID","pad":"${'x'.repeat(300)}`.slice(0, 256)
    eventsSpy.mockImplementation(async () => ({ events: EVENTS.map(e => ({ ...e, preview: cut, dimmed: e.offset !== 1 })), cursor: null, hasMore: false }))
    mount('/?src=topics:orders&f=dim:header:__TypeId__:Order&f=dim:json:$.deep.code:C1')
    await waitFor(() => expect(screen.getByTestId('stream-canvas').dataset.dimmed).toBe(String(EVENTS.length - 1)))
    for (const chip of screen.getAllByTestId('stream-chip')) expect(chip.getAttribute('data-dim-support')).toBe('ok')
    expect(screen.queryByTestId('stream-chip-note')).toBeNull()
  })

  it('I3: a JSON-path dim chip on truncated previews counts the events it cannot dim', async () => {
    const cut = `{"status":"PAID","pad":"${'x'.repeat(300)}`.slice(0, 256)
    eventsSpy.mockImplementation(async () => ({ events: EVENTS.map(e => (e.offset === 1 ? e : { ...e, preview: cut })), cursor: null, hasMore: false }))
    mount('/?src=topics:orders&f=dim:json:$.status:PAID')
    await waitFor(() => expect(screen.getByTestId('stream-chip').getAttribute('data-dim-support')).toBe('partial'))
    expect(screen.getByTestId('stream-chip-note').textContent).toBe("can't dim 2")
    expect(screen.getByTestId('stream-chip').getAttribute('title')).toContain('2 of 3 events')
  })

  it('I2: shows a colour legend with the values and counts in view', async () => {
    eventsSpy.mockImplementation(async () => ({ events: EVENTS.map((e, i) => ({ ...e, colour: i === 0 ? 'NEW' : 'PAID' })), cursor: null, hasMore: false }))
    mount('/?src=topics:orders&colour=messageType')
    await waitFor(() => expect(screen.getAllByTestId('stream-legend-entry').map(li => li.textContent)).toEqual(['PAID2', 'NEW1']))
    expect(screen.getByTestId('stream-legend').getAttribute('aria-label')).toBe('Colour legend: messageType')
  })

  it('sends only chips to the server with the hide chips, and dim chips only to events', async () => {
    mount('/?src=topics:orders&lanes=topic&f=only:messageType:PAID&f=dim:partition:0&f=hide:key:k1')
    await waitFor(() => expect(densitySpy).toHaveBeenCalled())
    const filters = [['filter', 'only:messageType:PAID'], ['filter', 'hide:key:k1']]
    const density = queryParams(densitySpy.mock.calls.at(-1)![0], true)
    expect(density.filter(([k]) => k === 'filter' || k === 'dim')).toEqual(filters)
    await waitFor(() => expect(eventsSpy).toHaveBeenCalled())
    const events = queryParams(eventsSpy.mock.calls.at(-1)![0], false, true)
    expect(events.filter(([k]) => k === 'filter' || k === 'dim')).toEqual([...filters, ['dim', 'partition:0']])
  })

  it('m3: the (none) legend swatch is neutral and outlined, not a palette colour', async () => {
    eventsSpy.mockImplementation(async () => ({ events: EVENTS.map((e, i) => ({ ...e, colour: i === 0 ? '(none)' : 'PAID' })), cursor: null, hasMore: false }))
    mount('/?src=topics:orders&colour=messageType')
    await waitFor(() => expect(screen.getAllByTestId('stream-legend-entry')).toHaveLength(2))
    const swatch = (text: string) => screen.getAllByTestId('stream-legend-entry').find(li => li.textContent?.startsWith(text))!.querySelector<HTMLElement>('.sv-swatch')!
    expect(swatch('(none)').getAttribute('data-none')).toBe('true')
    expect(swatch('(none)').style.background).not.toContain('--chart-cat')
    expect(swatch('(none)').style.borderStyle).toBe('dashed')
    expect(swatch('PAID').style.background).toContain('--chart-cat')
  })

  it('hovering or focusing a legend entry highlights its group on the canvas, without a URL change', async () => {
    eventsSpy.mockImplementation(async () => ({ events: EVENTS.map((e, i) => ({ ...e, colour: i === 0 ? 'NEW' : 'PAID' })), cursor: null, hasMore: false }))
    const router = mount('/?src=topics:orders&lanes=topic&colour=messageType')
    const paid = await screen.findByRole('button', { name: 'PAID' })
    const before = router.history.location.search
    const canvas = screen.getByTestId('stream-canvas')
    fireEvent.pointerEnter(paid)
    await waitFor(() => expect(canvas.dataset.highlight).toBe('PAID'))
    fireEvent.pointerLeave(paid)
    await waitFor(() => expect(canvas.dataset.highlight).toBeUndefined())
    fireEvent.focus(screen.getByRole('button', { name: 'NEW' }))
    await waitFor(() => expect(canvas.dataset.highlight).toBe('NEW'))
    expect(router.history.location.search).toBe(before)
  })

  it('a new colour dimension remounts the legend, which drops its highlight', async () => {
    eventsSpy.mockImplementation(async () => ({ events: EVENTS.map((e, i) => ({ ...e, colour: i === 0 ? 'NEW' : 'PAID' })), cursor: null, hasMore: false }))
    mount('/?src=topics:orders&lanes=topic&colour=messageType')
    const paid = await screen.findByRole('button', { name: 'PAID' })
    const canvas = screen.getByTestId('stream-canvas')
    fireEvent.pointerEnter(paid)
    await waitFor(() => expect(canvas.dataset.highlight).toBe('PAID'))
    const before = screen.getByTestId('stream-legend')
    commitText(pickerBox('Colour'), 'partition')
    await waitFor(() => expect(screen.getByTestId('stream-legend').getAttribute('aria-label')).toBe('Colour legend: partition'))
    expect(screen.getByTestId('stream-legend')).not.toBe(before)
    await waitFor(() => expect(canvas.dataset.highlight).toBeUndefined())
  })

  it('the event under the canvas pointer marks its legend entry (aria-current); leaving the canvas clears it', async () => {
    eventsSpy.mockImplementation(async () => ({ events: EVENTS.map((e, i) => ({ ...e, colour: i === 0 ? 'NEW' : 'PAID' })), cursor: null, hasMore: false }))
    mount('/?src=topics:orders&lanes=topic&colour=messageType')
    const fresh = await screen.findByRole('button', { name: 'NEW' })
    const canvas = screen.getByTestId('stream-canvas')
    await waitFor(() => expect(canvas.dataset.lanes).toBe('1'))
    // jsdom lays nothing out: sweep the lane left to right until the first event (offset 1, NEW) is under the pointer.
    for (let x = 0; x < STAGE_W && fresh.getAttribute('aria-current') !== 'true'; x += 2) {
      fireEvent.pointerMove(canvas, { clientX: x, clientY: AXIS_H + 20, pointerId: 1 })
    }
    expect(fresh.getAttribute('aria-current')).toBe('true')
    expect(screen.getByRole('button', { name: 'PAID' }).getAttribute('aria-current')).toBeNull()
    fireEvent.pointerLeave(canvas.parentElement!)
    await waitFor(() => expect(fresh.getAttribute('aria-current')).toBeNull())
  })

  it('clicking a legend entry pins a dim chip on its colour value; a second click removes it', async () => {
    eventsSpy.mockImplementation(async () => ({ events: EVENTS.map((e, i) => ({ ...e, colour: i === 0 ? 'NEW' : 'PAID' })), cursor: null, hasMore: false }))
    const router = mount('/?src=topics:orders&lanes=topic&colour=messageType')
    fireEvent.click(await screen.findByRole('button', { name: 'PAID' }))
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).getAll('p0.f')).toEqual(['dim:messageType:PAID']))
    expect(screen.getByRole('button', { name: 'PAID' }).getAttribute('aria-pressed')).toBe('true')
    fireEvent.click(screen.getByRole('button', { name: 'PAID' }))
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).getAll('p0.f')).toEqual([]))
  })

  it('on a single-source page a legend entry opens /timeline with this panel and the group\'s panel', async () => {
    eventsSpy.mockImplementation(async () => ({ events: EVENTS.map(e => ({ ...e, colour: 'PAID' })), cursor: null, hasMore: false }))
    fieldsSpy.mockResolvedValue({ paths: [], entityTypes: [], messageTypes: true, sampled: 1 })
    const router = mountLocked({ kind: 'topics', topics: ['orders'] })
    const paid = await screen.findByRole('button', { name: 'PAID' })
    expect(paid.title).toContain('Right-click to open it in a new timeline')
    fireEvent.contextMenu(paid)
    fireEvent.click(screen.getByRole('menuitem', { name: 'Open in a new timeline' }))
    await waitFor(() => expect(router.history.location.pathname).toBe('/timeline'))
    const p = new URLSearchParams(router.history.location.search)
    expect([p.get('p0.src'), p.get('p0.lanes'), p.get('p0.colour')]).toEqual(['topics:orders', 'topic', 'messageType'])
    expect([p.get('p1.src'), p.get('p1.lanes'), p.get('p1.colour')]).toEqual(['topics:orders', 'topic', 'messageType'])
    expect(p.getAll('p1.f')).toEqual(['only:messageType:PAID'])
    expect(p.get('p2.src')).toBeNull()
  })

  it('#19: a busy entity\'s trace is fetched around the selected event', async () => {
    const entity = { type: 'order', id: '1' }
    const withEntity = EVENTS.map(e => ({ ...e, entity }))
    const t = Date.parse(withEntity[1].timestamp)
    eventsSpy.mockImplementation(async (q, from, to) => {
      if ((q as { source: { kind: string } }).source.kind !== 'entity') return { events: withEntity, cursor: null, hasMore: false }
      if (to - from > 30 * 24 * 3_600_000) {
        return { events: Array.from({ length: 2000 }, (_, i) => ({ ...ev(1000 + i, from + i * 1000), entity })), cursor: 'c', hasMore: true }
      }
      return { events: withEntity, cursor: null, hasMore: false }
    })
    mount('/?src=topics:orders&sel=orders:0:2')
    await waitFor(() => expect(screen.getByTestId('stream-tab-trace').textContent).toBe('Trace (3)'))
    const traceCalls = eventsSpy.mock.calls.filter(c => (c[0] as { source: { kind: string } }).source.kind === 'entity')
    expect(traceCalls).toHaveLength(2)
    expect(traceCalls[1][1]).toBeLessThanOrEqual(t)
    expect(traceCalls[1][2]).toBeGreaterThan(t)
    fireEvent.click(screen.getByTestId('stream-tab-trace'))
    expect(screen.getByTestId('stream-panel-trace').textContent).toContain('2 / 3')
  })

  it('M4 + M5: Esc inside the docked panel gives focus to the canvas; the selection is announced', async () => {
    mount('/?src=topics:orders&sel=orders:0:2')
    const panel = await screen.findByTestId('stream-side-panel')
    await waitFor(() => expect(screen.getByTestId('stream-announce').textContent).toContain('offset 2'))
    screen.getByRole('button', { name: 'Close' }).focus()
    expect(panel.contains(document.activeElement)).toBe(true)
    fireEvent.click(screen.getByRole('button', { name: 'Close' }))
    await waitFor(() => expect(screen.queryByTestId('stream-side-panel')).toBeNull())
    expect(document.activeElement).toBe(screen.getByTestId('stream-canvas'))
  })

  it('opens an entity picked from the source picker suggestions', async () => {
    vi.spyOn(entitiesApi, 'list').mockResolvedValue([{ entityType: 'order' }] as never)
    vi.spyOn(cassettesApi, 'searchEntities').mockResolvedValue({ data: [{ entityType: 'order', entityId: 'o-7', lastSeen: '' }], hasMore: false } as never)
    const router = mount('/?src=topics:orders&lanes=topic')
    fireEvent.click(await screen.findByTestId('stream-source'))
    await screen.findByRole('button', { name: 'Entity type: order' })
    const id = screen.getByRole('combobox', { name: 'Entity id' })
    fireEvent.focus(id)
    fireEvent.change(id, { target: { value: 'o-' } })
    fireEvent.mouseDown(await screen.findByRole('option', { name: /o-7/ }))
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('p0.src')).toBe('entity:order:o-7'))
  })

  it('opens every entity of a type from the source picker, laned by topic and coloured by the type', async () => {
    vi.spyOn(entitiesApi, 'list').mockResolvedValue([{ entityType: 'order' }, { entityType: 'payment' }] as never)
    const router = mount('/?src=topics:orders&lanes=topic')
    fireEvent.click(await screen.findByTestId('stream-source'))
    await screen.findByRole('button', { name: /^Entity type timeline: / })
    const type = pickerBox('Entity type timeline')
    await waitFor(() => expect(optionsOf(type)).toEqual(['order', 'payment']))
    commitText(type, 'payment')
    fireEvent.click(screen.getByRole('button', { name: 'Open type' }))
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('p0.src')).toBe('entities:payment'))
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0]).toMatchObject({
      source: { kind: 'entityType', type: 'payment' }, lanesBy: 'topic', colourBy: 'entity:payment' }))
    expect(screen.getByTestId('stream-source').textContent).toBe('payment (all)')
  })

  it('offers an entity type source its own entity dimension', async () => {
    fieldsSpy.mockResolvedValue({ paths: [], entityTypes: ['order'], messageTypes: true, sampled: 1 })
    mount('/?src=entities:order')
    await waitFor(() => expect(pickerPill('Lanes')).toBe('Topic'))
    const lanes = pickerBox('Lanes')
    expect(optionsOf(lanes)).toContain('Entity · order')
  })

  it('× on Colour drops the colour from the density request and the URL; × on Lanes goes back to topic', async () => {
    const router = mount('/?src=topics:orders&lanes=partition&colour=messageType')
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0]).toMatchObject({ lanesBy: 'partition', colourBy: 'messageType' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Clear Colour' }))
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0].colourBy ?? null).toBeNull())
    expect(new URLSearchParams(router.history.location.search).get('colour')).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Reset Lanes' }))
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0].lanesBy).toBe('topic'))
    expect(pickerPill('Lanes')).toBe('Topic')
  })

  it('with entity lanes the colour offers only that entity type', async () => {
    fieldsSpy.mockResolvedValue({ paths: [], entityTypes: ['order', 'customer'], messageTypes: false, sampled: 1 })
    mount('/?src=topics:orders&lanes=entity:order')
    const lanes = await waitFor(() => pickerBox('Lanes'))
    await waitFor(() => expect(optionsOf(lanes)).toContain('Entity · customer'))
    expect(optionsOf(pickerBox('Colour')).filter(o => o.startsWith('Entity ·'))).toEqual(['Entity · order'])
  })

  it('changing lanes to another entity type clears a colour of a different entity type', async () => {
    fieldsSpy.mockResolvedValue({ paths: [], entityTypes: ['order', 'customer'], messageTypes: false, sampled: 1 })
    const router = mount('/?src=topics:orders&lanes=entity:order&colour=entity:order')
    const lanes = await waitFor(() => pickerBox('Lanes'))
    await waitFor(() => expect(optionsOf(lanes)).toContain('Entity · customer'))
    commitText(lanes, 'entity:customer')
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0]).toMatchObject({ lanesBy: 'entity:customer', colourBy: null }))
    expect(new URLSearchParams(router.history.location.search).get('p0.colour')).toBeNull()
    expect(JSON.parse(localStorage.getItem('joxette.timeline.grouping.orders')!)).toEqual({ lanesBy: 'entity:customer', colourBy: null })
  })

  it('a source change clears the per-lane colours', async () => {
    vi.spyOn(topicsApi, 'list').mockResolvedValue([
      { topic: 'orders', mode: 'general', paused: false }, { topic: 'payments', mode: 'general', paused: false },
    ] as unknown as Awaited<ReturnType<typeof topicsApi.list>>)
    const router = mount('/?src=topics:orders&lanes=topic&lc=ff0000:orders')
    fireEvent.click(await screen.findByTestId('stream-source'))
    fireEvent.click(await screen.findByRole('button', { name: /payments/ }))
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('p0.src')).toBe('topics:orders,payments'))
    expect(new URLSearchParams(router.history.location.search).getAll('p0.lc')).toEqual([])
  })

  it('changing the entity type in the source picker clears the entity id', async () => {
    vi.spyOn(entitiesApi, 'list').mockResolvedValue([{ entityType: 'order' }, { entityType: 'payment' }] as never)
    mount('/?src=entity:order:o-7&lanes=topic')
    fireEvent.click(await screen.findByTestId('stream-source'))
    const id = await screen.findByRole('combobox', { name: 'Entity id' })
    expect((id as HTMLInputElement).value).toBe('o-7')
    const type = pickerBox('Entity type')
    await waitFor(() => expect(optionsOf(type)).toEqual(['order', 'payment']))
    commitText(type, 'payment')
    expect((screen.getByRole('combobox', { name: 'Entity id' }) as HTMLInputElement).value).toBe('')
  })
})
