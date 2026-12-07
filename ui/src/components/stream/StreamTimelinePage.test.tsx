// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi, type MockInstance } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { FC } from 'react'
import { RouterProvider, createMemoryHistory, createRootRoute, createRoute, createRouter } from '@tanstack/react-router'
import { streamTimelineApi, type DensityResponse, type StreamEvent } from '../../api/streamTimeline'
import { topicsApi } from '../../api/client'
import { DEFAULT_SPAN_MS, setWindow, timeWindowStore, URL_SPAN_BOUNDS } from '../../stores/timeWindow'
import { URL_WRITE_SETTLE_MS } from '../TimeWindowUrlSync'
import { FakeEventSource } from '../../test/fakeEventSource'
import { StreamTimelinePage } from './StreamTimelinePage'
import { encodeSource } from './streamUrlState'

// pragmatic-drag-and-drop needs real HTML5 drag events; record its configs and drive them directly.
type DndArgs = { source: { data: Record<string, unknown> } }
interface TargetCfg { element: HTMLElement; canDrop?(a: DndArgs): boolean; onDragEnter?(a: DndArgs): void; onDrop?(a: DndArgs): void }
interface MonitorCfg { canMonitor?(a: DndArgs): boolean; onDragStart?(a: DndArgs): void; onDrop?(a: DndArgs): void }
const dnd = vi.hoisted(() => ({ targets: new Set<unknown>(), monitors: new Set<unknown>() }))
vi.mock('@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter', () => ({
  draggable: () => () => {},
  dropTargetForElements: (cfg: unknown) => { dnd.targets.add(cfg); return () => { dnd.targets.delete(cfg) } },
  monitorForElements: (cfg: unknown) => { dnd.monitors.add(cfg); return () => { dnd.monitors.delete(cfg) } },
}))
const targetOn = (el: HTMLElement) => [...dnd.targets as Set<TargetCfg>].find(t => t.element === el)
/** A split drag in progress: the monitors that accept it see it start. */
function startDrag(data: Record<string, unknown>) {
  act(() => { for (const m of dnd.monitors as Set<MonitorCfg>) if (m.canMonitor?.({ source: { data } }) !== false) m.onDragStart?.({ source: { data } }) })
}
function endDrag(target: HTMLElement | null, data: Record<string, unknown>) {
  act(() => {
    const t = target ? targetOn(target) : undefined
    if (t && t.canDrop?.({ source: { data } }) !== false) t.onDrop?.({ source: { data } })
    for (const m of dnd.monitors as Set<MonitorCfg>) if (m.canMonitor?.({ source: { data } }) !== false) m.onDrop?.({ source: { data } })
  })
}
const split = (panel: number, lanesBy: string, lane: string, source = { kind: 'topics', topics: ['orders'] }) =>
  ({ type: 'stream-lane-split', panel, lane, lanesBy, source })
const legend = (panel: number, value: string, source = { kind: 'topics', topics: ['orders'] }) =>
  ({ type: 'stream-legend-group', panel, source, lanesBy: 'topic', dimension: 'messageType', value })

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
/** Types a dimension into a Lanes / Colour box and commits it with Enter. */
/** A picker's search box; a chosen value shows as a pill, which is clicked first to swap the box in. */
const pickerBox = (name: string, root: { getByRole: typeof screen.getByRole; queryByRole: typeof screen.queryByRole } = screen) => {
  if (!root.queryByRole('combobox', { name })) fireEvent.click(root.getByRole('button', { name: new RegExp(`^${name}: `) }))
  return root.getByRole('combobox', { name }) as HTMLInputElement
}
const commitText = (box: HTMLElement, text: string) => {
  fireEvent.focus(box)
  fireEvent.change(box, { target: { value: text } })
  fireEvent.keyDown(box, { key: 'Enter' })
}

beforeEach(() => {
  vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() {} })
  vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockReturnValue(STAGE_W)
  vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(null)
  FakeEventSource.install()
  densitySpy = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(DENSITY)
  vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: EVENTS, cursor: null, hasMore: false })
  vi.spyOn(streamTimelineApi, 'eventRecord').mockResolvedValue(null)
  vi.spyOn(streamTimelineApi, 'fields').mockResolvedValue({ paths: [], entityTypes: [], messageTypes: false, sampled: 0 })
  vi.spyOn(streamTimelineApi, 'headerKeys').mockResolvedValue({ keys: [], sampled: 0 })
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

  it('titles an entity type panel "<type> (all)"', async () => {
    mountPage('/?p0.src=entities:order&p1.src=topics:payments&p1.lanes=topic')
    expect(await screen.findByText('Timeline 1 · order (all)')).toBeTruthy()
    await waitFor(() => expect(densitySpy.mock.calls.find(c => c[0].source.kind === 'entityType')?.[0].lanesBy).toBe('topic'))
  })

  it('Fit spans every panel\'s source and Back returns to the shared view before it', async () => {
    vi.spyOn(streamTimelineApi, 'range').mockImplementation(async s => (s.kind === 'topics' && s.topics[0] === 'orders'
      ? { from: '2025-12-01T00:00:00Z', to: '2025-12-01T01:00:00Z' } : { from: '2025-12-02T00:00:00Z', to: '2025-12-02T01:00:00Z' }))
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

  it('Fit on a single entity type timeline fits that type\'s recorded range', async () => {
    const range = vi.spyOn(streamTimelineApi, 'range').mockResolvedValue({ from: '2025-12-02T00:00:00Z', to: '2025-12-02T01:00:00Z' })
    mountPage('/?p0.src=entities:order')
    const fit = await screen.findByTestId('stream-fit') as HTMLButtonElement
    expect(fit.disabled).toBe(false)
    expect(fit.title).toBe('Fit the whole recording')
    fireEvent.click(fit)
    await waitFor(() => expect(timeWindowStore.state.to).toBeGreaterThan(Date.parse('2025-12-02T01:00:00Z')))
    expect(timeWindowStore.state.from).toBeLessThan(Date.parse('2025-12-02T00:00:00Z'))
    expect(range).toHaveBeenCalledWith({ kind: 'entityType', type: 'order' })
    expect(screen.queryByRole('alert')).toBeNull()
  })

  it('Fit on an entity type stacked with topics spans both ranges', async () => {
    vi.spyOn(streamTimelineApi, 'range').mockImplementation(async s => (s.kind === 'entityType'
      ? { from: '2025-11-30T00:00:00Z', to: '2025-11-30T01:00:00Z' } : { from: '2025-12-02T00:00:00Z', to: '2025-12-02T01:00:00Z' }))
    mountPage('/?p0.src=entities:order&p1.src=topics:payments&p1.lanes=topic')
    await screen.findAllByTestId(/^stream-panel-\d$/)
    fireEvent.click(screen.getByTestId('stream-fit'))
    await waitFor(() => expect(timeWindowStore.state.to).toBeGreaterThan(Date.parse('2025-12-02T01:00:00Z')))
    expect(timeWindowStore.state.from).toBeLessThan(Date.parse('2025-11-30T00:00:00Z'))
    expect(screen.queryByText('No recorded range to fit')).toBeNull()
  })

  it('one side panel at a time: the latest selection wins even when an older panel\'s ?sel= write is still pending', async () => {
    const router = mountPage(`${TWO}&p0.sel=orders:0:1`)
    const [p0, p1] = await screen.findAllByTestId(/^stream-panel-\d$/)
    await within(p0).findByTestId('stream-side-panel')
    // Panel 1 steps from the page (its ?sel= write is pending), then panel 2 selects from its own canvas.
    fireEvent.keyDown(window, { key: 'ArrowRight' })
    fireEvent.keyDown(within(p1).getByTestId('stream-canvas'), { key: 'ArrowRight' })
    // A URL write in panel 2 lands its selection at once; panel 1's pending write must not land after it.
    commitText(pickerBox('Lanes', within(p1)), 'partition')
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

  it('a split drag shows the drop zone; dropping there opens the lane in a new timeline', async () => {
    const router = mountPage('/?p0.src=topics:orders&p0.lanes=partition')
    await screen.findAllByTestId(/^stream-panel-\d$/)
    expect(screen.queryByTestId('stream-split-zone')).toBeNull()
    startDrag({ 'joxette:stream-lane': true, lane: '1' })                  // a reorder shows no zone
    expect(screen.queryByTestId('stream-split-zone')).toBeNull()
    const d = split(0, 'partition', '1')
    startDrag(d)
    const zone = screen.getByTestId('stream-split-zone')
    expect(zone.textContent).toBe('Drop to open in a new timeline')
    endDrag(zone, d)
    await waitFor(() => expect(params(router).get('p1.src')).toBe('topics:orders'))
    expect(params(router).getAll('p1.f')).toEqual(['dim:partition:1'])
    expect(params(router).get('p1.lanes')).toBe('partition')
    expect(params(router).getAll('p1.pin')).toEqual(['1'])
    expect(screen.queryByTestId('stream-split-zone')).toBeNull()
    expect(await screen.findAllByTestId(/^stream-panel-\d$/)).toHaveLength(2)
  })

  it('the drop zone is disabled with 6 timelines', async () => {
    const router = mountPage(`/?${[0, 1, 2, 3, 4, 5].map(i => `p${i}.src=topics:orders&p${i}.lanes=topic`).join('&')}`)
    expect(await screen.findAllByTestId(/^stream-panel-\d$/)).toHaveLength(6)
    const d = split(0, 'topic', 'orders')
    startDrag(d)
    const zone = screen.getByTestId('stream-split-zone')
    expect(zone.getAttribute('aria-disabled')).toBe('true')
    expect(zone.title).toBe('At most 6 timelines')
    endDrag(zone, d)
    expect(params(router).get('p6.src')).toBeNull()
  })

  it('a legend drag shows the drop zone; dropping opens a panel keeping only that colour group', async () => {
    const router = mountPage('/?p0.src=topics:orders&p0.lanes=topic&p0.colour=messageType')
    await screen.findAllByTestId(/^stream-panel-\d$/)
    const d = legend(0, 'OrderPaid')
    startDrag(d)
    const zone = screen.getByTestId('stream-split-zone')
    expect(zone.textContent).toBe('Drop to open in a new timeline')
    endDrag(zone, d)
    await waitFor(() => expect(params(router).get('p1.src')).toBe('topics:orders'))
    expect(params(router).get('p1.lanes')).toBe('topic')
    expect(params(router).get('p1.colour')).toBe('messageType')
    expect(params(router).getAll('p1.f')).toEqual(['only:messageType:OrderPaid'])
    expect(params(router).getAll('p1.pin')).toEqual([])
    expect(screen.queryByTestId('stream-split-zone')).toBeNull()
    expect(await screen.findAllByTestId(/^stream-panel-\d$/)).toHaveLength(2)
  })

  it('a legend drag never adds a 7th timeline and is never dropped on a panel', async () => {
    const router = mountPage(`/?${[0, 1, 2, 3, 4, 5].map(i => `p${i}.src=topics:orders&p${i}.lanes=topic`).join('&')}`)
    const roots = await screen.findAllByTestId('stream-timeline')
    const d = legend(0, 'OrderPaid')
    startDrag(d)
    const zone = screen.getByTestId('stream-split-zone')
    expect(zone.getAttribute('aria-disabled')).toBe('true')
    endDrag(zone, d)
    expect(params(router).get('p6.src')).toBeNull()
    expect(targetOn(roots[1])!.canDrop!({ source: { data: d } })).toBe(false)
  })

  it('a lane dropped on another timeline pins there with the same lanes, else adds a dim chip; never on its own', async () => {
    const router = mountPage('/?p0.src=topics:orders&p0.lanes=partition&p1.src=topics:payments&p1.lanes=partition&p2.src=topics:payments&p2.lanes=topic')
    const roots = await screen.findAllByTestId('stream-timeline')
    expect(roots).toHaveLength(3)
    const d = split(0, 'partition', '3')
    startDrag(d)
    expect(targetOn(roots[0])!.canDrop!({ source: { data: d } })).toBe(false)
    endDrag(roots[1], d)
    await waitFor(() => expect(params(router).getAll('p1.pin')).toEqual(['3']))
    endDrag(roots[2], d)
    await waitFor(() => expect(params(router).getAll('p2.f')).toEqual(['dim:partition:3']))
    expect(params(router).getAll('p0.pin')).toEqual([])
  })

  it('a panel drops its drop highlight when its target is re-registered mid-drag', async () => {
    mountPage(TWO)
    const roots = await screen.findAllByTestId('stream-timeline')
    const d = split(0, 'topic', 'orders')
    startDrag(d)
    act(() => targetOn(roots[1])!.onDragEnter!({ source: { data: d } }))
    expect(roots[1].classList.contains('split-target')).toBe(true)
    commitText(pickerBox('Lanes', within(roots[1])), 'partition')
    await waitFor(() => expect(roots[1].classList.contains('split-target')).toBe(false))
  })
})
