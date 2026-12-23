// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider, notifyManager } from '@tanstack/react-query'
import { EditorView, runScopeHandlers } from '@codemirror/view'
import { undo } from '@codemirror/commands'
import { cassettesApi, solRecipesApi, streamsApi, type SolBatchResult, type SolHints, type SolGroupsBody, type SolGroupsResult, type SolModelRow, type SolRecipe, type StreamDefinition } from '../../api/client'
import { ApiProblem } from '../../api/problem'
import { ToastProvider } from '../Toast'
import { StreamEditor, defaultStreamSol } from './StreamEditor'
import type { SolParam } from './solParams'
import { createElement } from 'react'

const seenRows = vi.hoisted(() => ({ list: [] as (number[] | undefined)[], last: null as null | { split?: string; marks?: string } }))
vi.mock('../stream/SequenceCanvas', async (orig) => {
  const m = await orig<typeof import('../stream/SequenceCanvas')>()
  return {
    ...m, SequenceCanvas: (p: Parameters<typeof m.SequenceCanvas>[0]) => {
      seenRows.list.push(p.rows)
      seenRows.last = { split: p.split, marks: p.marks }
      return createElement(m.SequenceCanvas, p)
    },
  }
})
import { ROW_H } from '../stream/sequenceLayout'
import { EMPTY_SUNBURST, EXAMPLE_EXTRAS, builtInRecipes, savedRecipe, groupRow, groupsResult, withWholePiece, recordedOf, sunburstNode } from './testFixtures'

const navigate = vi.fn()
const nav = vi.hoisted(() => ({ router: null as unknown as FakeRouter }))
vi.mock('@tanstack/react-router', async (orig) => {
  const m = await orig<typeof import('@tanstack/react-router')>()
  return { useNavigate: () => navigate, useRouter: () => nav.router, createMemoryHistory: m.createMemoryHistory }
})
import { createMemoryHistory } from '@tanstack/react-router'

type FakeRouter = { history: ReturnType<typeof createMemoryHistory>; state: { status: 'idle'; resolvedLocation: { pathname: string } }; _scroll: { n: boolean } }
function fakeRouter(path: string): FakeRouter {
  const history = createMemoryHistory({ initialEntries: [path] })
  return { history, state: { status: 'idle', resolvedLocation: { pathname: history.location.pathname } }, _scroll: { n: true } }
}
const search = () => new URLSearchParams(nav.router.history.location.search)

// jsdom lacks the layout APIs CodeMirror measures with
Range.prototype.getClientRects = () => ({ length: 0, item: () => null, [Symbol.iterator]: function* () {} }) as unknown as DOMRectList
Range.prototype.getBoundingClientRect = () => new DOMRect(0, 0, 0, 0)

const DEFAULT = 'match created >> * >> paid\nfilter MATCHED'

interface Call { query: string; opts: Record<string, unknown>; resolve(r: SolBatchResult): void; reject(e: unknown): void }
let calls: Call[]

const model = (): SolModelRow[] => [
  { label: null, gap: false, count: 2, kind: 'prefix', element: null, sourceStart: null, sourceEnd: null, medianOriginalMs: null, p90OriginalMs: null, reached: 2, optional: true },
  { label: 'created', gap: false, count: 2, kind: 'tag', element: 0, sourceStart: 6, sourceEnd: 13, medianOriginalMs: null, p90OriginalMs: null, reached: 2, optional: false },
  { label: null, gap: true, count: 2, kind: 'gap', element: 1, sourceStart: 17, sourceEnd: 18, medianOriginalMs: 1000, p90OriginalMs: 2000, reached: 2, optional: true },
  { label: 'paid', gap: false, count: 2, kind: 'tag', element: 2, sourceStart: 22, sourceEnd: 26, medianOriginalMs: null, p90OriginalMs: null, reached: 2, optional: false },
  { label: null, gap: false, count: 2, kind: 'suffix', element: null, sourceStart: null, sourceEnd: null, medianOriginalMs: null, p90OriginalMs: null, reached: 2, optional: true },
]

const seg = (kind: 'prefix' | 'tag' | 'gap' | 'suffix', label: string | null, element: number | null, from: number, to: number) =>
  ({ kind, label, element, from, to, count: to - from, firstTs: null, lastTs: null, originalMs: 0, replayedMs: 0 })

const result = (entityIds: string[] = ['e-1']): SolBatchResult => ({
  totalSequences: entityIds.length, entityTotal: 5364, matchedSequences: entityIds.length, model: entityIds.length ? model() : [],
  examples: entityIds.map((entityId) => withWholePiece({
    entityId, events: ['created', 'x', 'paid'], tags: {}, matched: true, truncated: false,
    segments: [seg('tag', 'created', 0, 0, 1), seg('gap', null, 1, 1, 2), seg('tag', 'paid', 2, 2, 3)],
    timestamps: [], originalTotalMs: 1000, replayedTotalMs: 1000, ...EXAMPLE_EXTRAS,
  })),
  originalTotalMs: 1000, replayedTotalMs: 1000, matchOperation: 0, params: [], next: [], sunburst: EMPTY_SUNBURST,
})

const saved: StreamDefinition = {
  id: 'orders', name: 'Orders', entityType: 'order', sol: DEFAULT, solOutput: 'events', output: 'events',
  createdAt: '2026-12-01T00:00:00Z', updatedAt: '2026-12-01T00:00:00Z',
}

beforeEach(() => {
  vi.useFakeTimers()
  calls = []
  navigate.mockReset()
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
  vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockReturnValue(
    { x: 0, y: 0, left: 0, top: 0, width: 1000, height: 400, right: 1000, bottom: 400, toJSON: () => ({}) } as DOMRect)
  vi.spyOn(cassettesApi, 'getEntityMessageTypes').mockResolvedValue(['created', 'paid'])
  vi.spyOn(cassettesApi, 'getEntityFields').mockResolvedValue([])
  vi.spyOn(cassettesApi, 'getEntitySolFields').mockResolvedValue([])
  vi.spyOn(cassettesApi, 'solHints').mockResolvedValue({ sampledPerEvent: 200, events: [], eventsCut: false })
  vi.spyOn(solRecipesApi, 'list').mockResolvedValue(builtInRecipes())
  nav.router = fakeRouter('/streams/new?entityType=order')
  // query results reach the components in the same act() as the resolve (the default defers them to a timer)
  notifyManager.setScheduler((cb) => cb())
  sessionStorage.clear()
  vi.spyOn(cassettesApi, 'solExamplesPage').mockImplementation((_t, body) =>
    new Promise<SolBatchResult>((resolve, reject) => { calls.push({ query: body.query, opts: body as unknown as Record<string, unknown>, resolve, reject }) }))
  vi.spyOn(cassettesApi, 'solExamples').mockImplementation(() => new Promise(() => {}))
  localStorage.clear()
  vi.spyOn(streamsApi, 'create').mockImplementation(async (req) => ({ ...saved, ...req }) as StreamDefinition)
  vi.spyOn(streamsApi, 'update').mockImplementation(async (id, req) => ({ ...saved, ...req, id }) as StreamDefinition)
})
afterEach(() => {
  cleanup()
  notifyManager.setScheduler((cb) => { setTimeout(cb, 0) })
  vi.useRealTimers()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms) })

async function setup(stream: StreamDefinition | null = null, path?: string,
  qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })) {
  if (path) nav.router = fakeRouter(path)
  else if (stream) nav.router = fakeRouter(`/streams/${stream.id}/edit`)
  render(
    <QueryClientProvider client={qc}>
      <ToastProvider><StreamEditor entityType="order" stream={stream} /></ToastProvider>
    </QueryClientProvider>,
  )
  await advance(0)
}

function view(): EditorView {
  return EditorView.findFromDOM(screen.getByTestId('sol-editor').querySelector('.cm-editor') as HTMLElement)!
}
const text = () => view().state.doc.toString()
const type = (doc: string) => act(() => { view().dispatch({ changes: { from: 0, to: view().state.doc.length, insert: doc } }) })

describe('defaultStreamSol', () => {
  it.each([
    [['created', 'paid', 'shipped'], 'match created >> * >> paid\nfilter MATCHED'],
    [['created'], 'match event_a >> * >> event_b\nfilter MATCHED'],
    [[], 'match event_a >> * >> event_b\nfilter MATCHED'],
    [['orders.events', "it's", 'created'], "match 'orders.events' >> * >> 'it''s'\nfilter MATCHED"],
  ])('%j → %j', (types, expected) => {
    expect(defaultStreamSol(types)).toBe(expected)
  })
})

describe('StreamEditor', () => {
  it('starts a new stream with the default SOL and previews it 300 ms later', async () => {
    await setup()
    expect(text()).toBe(DEFAULT)
    await advance(299)
    expect(calls).toHaveLength(0)
    await advance(1)
    expect(calls).toHaveLength(1)
    expect(calls[0].query).toBe(DEFAULT)
    expect(calls[0].opts).toMatchObject({ speed: 1, includeUnmatched: false })
    expect(calls[0].opts.cursor ?? null).toBeNull()
  })

  it('reaching the end of the rows loads the next page and writes pages=2', async () => {
    await setup(saved)
    await advance(300)
    const ids = Array.from({ length: 30 }, (_, i) => `e-${i}`)
    await act(async () => { calls[0].resolve({ ...result(ids), nextCursor: 'c1' }) })
    expect(calls).toHaveLength(1)
    const scroller = screen.getByTestId('sequence-scroll')
    scroller.scrollTop = 30 * 44 - 400
    fireEvent.scroll(scroller)
    await advance(0)
    expect(calls).toHaveLength(2)
    expect(calls[1].opts).toMatchObject({ cursor: 'c1', query: DEFAULT })
    await act(async () => { calls[1].resolve(result(['f-1'])) })
    expect(search().get('pages')).toBe('2')
    expect(screen.getByTestId('preview-status').textContent).toMatch(/^all 1 entities scanned · /)
    expect(screen.queryByRole('button', { name: 'Load next 100' })).toBeNull()
  })

  it('starts over at page 1 when the message types change', async () => {
    const withTypes = (types: string[]): StreamDefinition =>
      ({ ...saved, source: { messageTypes: types } }) as StreamDefinition
    nav.router = fakeRouter('/streams/orders/edit')
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const el = (st: StreamDefinition) => (
      <QueryClientProvider client={qc}>
        <ToastProvider><StreamEditor entityType="order" stream={st} /></ToastProvider>
      </QueryClientProvider>)
    const { rerender } = render(el(withTypes(['created'])))
    await advance(300)
    await act(async () => { calls[0].resolve({ ...result(), nextCursor: 'c1' }) })
    rerender(el(withTypes(['created', 'paid'])))
    await advance(300)
    const last = calls[calls.length - 1].opts
    expect(last).toMatchObject({ messageTypes: ['created', 'paid'] })
    expect(last.cursor ?? null).toBeNull()
  })

  it('Include unmatched sends includeUnmatched from page 1 and goes in the URL', async () => {
    await setup(saved)
    await advance(300)
    // one short row: the rows' end is in view at once, so page 2 loads by itself
    await act(async () => { calls[0].resolve({ ...result(), nextCursor: 'c1' }) })
    await advance(0)
    expect(calls[1].opts.cursor).toBe('c1')
    await act(async () => { calls[1].resolve(result(['e-2'])) })
    expect(search().get('pages')).toBe('2')
    fireEvent.click(screen.getByRole('checkbox', { name: 'Include unmatched' }))
    await advance(0)
    expect(calls).toHaveLength(3)
    expect(calls[2].opts).toMatchObject({ includeUnmatched: true })
    expect(calls[2].opts.cursor ?? null).toBeNull()
    expect(search().get('unmatched')).toBe('true')
    expect(search().has('pages')).toBe(false)
  })

  it('a URL sol wins over the saved query, is marked unsaved, and Save drops it', async () => {
    const draft = 'match created >> paid'
    await setup(saved, `/streams/orders/edit?sol=${encodeURIComponent(draft)}&tab=barcode`)
    expect(text()).toBe(draft)
    expect(screen.getByText('unsaved changes')).toBeTruthy()
    await advance(300)
    expect(calls[0].query).toBe(draft)
    await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Save' })) })
    expect(streamsApi.update).toHaveBeenCalledWith('orders', expect.objectContaining({ sol: draft }))
    await advance(300)
    expect(search().has('sol')).toBe(false)
    expect(search().get('tab')).toBe('barcode')
    expect(screen.queryByText('unsaved changes')).toBeNull()
  })

  it('editing writes the query to the URL; the saved text keeps it out', async () => {
    await setup(saved)
    expect(search().has('sol')).toBe(false)
    type('match created >> paid')
    await advance(300)
    expect(search().get('sol')).toBe('match created >> paid')
    expect(screen.getByText('unsaved changes')).toBeTruthy()
    type(DEFAULT)
    await advance(300)
    expect(search().has('sol')).toBe(false)
  })

  it('rapid typing writes sol to the URL once, after the debounce; the example goes at once', async () => {
    await setup(saved, '/streams/orders/edit?example=e1')
    const replace = vi.spyOn(nav.router.history, 'replace')
    type('match created')
    expect(search().has('example')).toBe(false)
    await advance(100)
    type('match created >>')
    await advance(100)
    type('match created >> paid')
    await advance(299)
    expect(search().has('sol')).toBe(false)
    await advance(1)
    expect(search().get('sol')).toBe('match created >> paid')
    const solWrites = replace.mock.calls.filter(([href]) => String(href).includes('sol='))
    expect(solWrites).toHaveLength(1)
  })

  it('a query too long for the link says so and stays in the editor', async () => {
    await setup(saved)
    const long = `match created >> paid\nfilter MATCHED${' '.repeat(7000)}`
    type(long)
    await advance(300)
    expect(search().has('sol')).toBe(false)
    expect(screen.getByText('Query too long to keep in the link — a refresh reverts to the saved query')).toBeTruthy()
    expect(text()).toBe(long)
  })

  it('pages=50 restores 20 pages, then the saved scroll offset', async () => {
    const path = '/streams/orders/edit?pages=50'
    sessionStorage.setItem(`sol-preview-scroll:/streams/orders/edit?pages=20`, '200')
    await setup(saved, path)
    // pages=50 restores at most 20 pages, written back as pages=20 once restored
    await advance(300)
    for (let i = 0; i < 25 && calls.length > i; i++) {
      const ids = Array.from({ length: 30 }, (_, j) => `e-${i}-${j}`)
      await act(async () => { calls[i].resolve({ ...result(ids), nextCursor: `c${i + 1}` }) })
      await advance(0)
    }
    expect(calls).toHaveLength(20)
    expect(calls[19].opts.cursor).toBe('c19')
    expect(search().get('pages')).toBe('20')
    expect(screen.getByTestId('sequence-scroll').scrollTop).toBe(200)
  })

  it('selecting a row writes example; a changed query clears it', async () => {
    await setup(saved)
    await advance(300)
    await act(async () => { calls[0].resolve(result(['e1', 'e2'])) })
    fireEvent.click(within(screen.getByRole('list', { name: 'Sequence elements' })).getByRole('button', { name: 'entity e2' }))
    expect(search().get('example')).toBe('e2')
    type('match created >> paid')
    expect(search().has('example')).toBe(false)
  })

  it('an example not in the restored rows is cleared', async () => {
    await setup(saved, '/streams/orders/edit?example=gone')
    await advance(300)
    await act(async () => { calls[0].resolve(result(['e1', 'e2'])) })
    expect(search().has('example')).toBe(false)
  })

  it('a new stream keeps a linked example across its generated starting query', async () => {
    await setup(null, '/streams/new?entityType=order&example=e2')
    await advance(300)
    await act(async () => { calls[0].resolve(result(['e1', 'e2'])) })
    expect(search().get('example')).toBe('e2')
    expect(screen.getByText('e2 · how it replays')).toBeTruthy()
  })

  it('keeps one scroll entry per editor as the URL changes', async () => {
    await setup(saved)
    await advance(300)
    await act(async () => { calls[0].resolve(result(Array.from({ length: 30 }, (_, i) => `e-${i}`))) })
    const scroller = screen.getByTestId('sequence-scroll')
    scroller.scrollTop = 100
    fireEvent.scroll(scroller)
    expect(sessionStorage.getItem('sol-preview-scroll:/streams/orders/edit')).toBe('100')
    type('match created >> paid')
    await advance(300)
    const key = `sol-preview-scroll:/streams/orders/edit?sol=${new URLSearchParams({ x: 'match created >> paid' }).toString().slice(2)}`
    expect(sessionStorage.getItem(key)).toBe('100')
    expect(sessionStorage.getItem('sol-preview-scroll:/streams/orders/edit')).toBeNull()
    expect(sessionStorage.length).toBe(1)
  })

  it('an example in the rows selects its session', async () => {
    await setup(saved, '/streams/orders/edit?example=e2')
    await advance(300)
    await act(async () => { calls[0].resolve(result(['e1', 'e2'])) })
    expect(search().get('example')).toBe('e2')
    expect(screen.getByText('e2 · how it replays')).toBeTruthy()
  })

  it('a page without rows keeps scanning until a row or the end', async () => {
    await setup(saved)
    await advance(300)
    await act(async () => { calls[0].resolve({ ...result([]), totalSequences: 1000, nextCursor: 'c1' }) })
    await advance(0)
    expect(calls).toHaveLength(2)
    expect(calls[1].opts.cursor).toBe('c1')
    await act(async () => { calls[1].resolve({ ...result([]), totalSequences: 1500 }) })
    await advance(0)
    expect(calls).toHaveLength(2)
    expect(screen.getByTestId('preview-status').textContent).toBe('no matches in 1500 entities scanned')
  })

  const keepScanning = () => screen.queryByRole('button', { name: 'Keep scanning' })
  /** Resolves every open call with `page(i)` until no new call starts. */
  async function answerAll(page: (i: number) => SolBatchResult) {
    for (let i = 0; i < 40 && i < calls.length; i++) {
      await act(async () => { calls[i].resolve(page(i)) })
      await advance(0)
    }
  }
  const empty = (i: number): SolBatchResult => ({ ...result([]), totalSequences: (i + 1) * 1000, entityTotal: 50_000, nextCursor: `c${i + 1}` })
  const oneRow = (i: number): SolBatchResult => ({ ...result([`e-${i}`]), entityTotal: 50_000, nextCursor: `c${i + 1}` })

  it('a query matching nothing stops after 4 requests and offers Keep scanning for 4 more', async () => {
    await setup(saved)
    await advance(300)
    await answerAll(empty)
    expect(calls).toHaveLength(4)
    expect(screen.getByTestId('preview-status').textContent).toMatch(/^4000 of 50000 entities scanned · 0 matched/)
    act(() => { fireEvent.click(keepScanning()!) })
    await advance(0)
    await answerAll(empty)
    expect(calls).toHaveLength(8)
    expect(calls[7].opts.cursor).toBe('c7')
    expect(keepScanning()).toBeTruthy()
  })

  it('filling the viewport stops after 4 requests; a user scroll to the end loads and resets the count', async () => {
    await setup(saved)
    await advance(300)
    await answerAll(oneRow)
    expect(calls).toHaveLength(4)
    expect(keepScanning()).toBeTruthy()
    const scroller = screen.getByTestId('sequence-scroll')
    scroller.scrollTop = 1
    fireEvent.scroll(scroller)
    await advance(0)
    expect(calls).toHaveLength(5)
    expect(calls[4].opts.cursor).toBe('c4')
    expect(keepScanning()).toBeNull()
    await answerAll(oneRow)
    expect(calls).toHaveLength(8)
    expect(keepScanning()).toBeTruthy()
  })

  it('a new query object starts a new count', async () => {
    await setup(saved)
    await advance(300)
    await answerAll(empty)
    expect(calls).toHaveLength(4)
    type('match created >> paid')
    await advance(300)
    expect(calls).toHaveLength(5)
    expect(calls[4].opts.cursor ?? null).toBeNull()
    expect(keepScanning()).toBeNull()
    await answerAll(empty)
    expect(calls).toHaveLength(8)
    expect(keepScanning()).toBeTruthy()
  })

  it('a failed next page keeps the rows undimmed and offers Retry, which appends it and re-arms scrolling', async () => {
    await setup(saved)
    await advance(300)
    await act(async () => { calls[0].resolve({ ...result(Array.from({ length: 30 }, (_, i) => `e-${i}`)), nextCursor: 'c1' }) })
    const scroller = screen.getByTestId('sequence-scroll')
    scroller.scrollTop = 30 * 44 - 400
    fireEvent.scroll(scroller)
    await advance(0)
    expect(calls).toHaveLength(2)
    await act(async () => { calls[1].reject(new ApiProblem(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE', detail: 'busy' })) })
    await advance(0)
    expect(screen.getByTestId('sequence-root').getAttribute('data-dimmed')).toBe('false')
    expect(screen.queryByTestId('sol-error')).toBeNull()
    expect(screen.queryByRole('alert')).toBeNull()
    fireEvent.scroll(scroller)
    await advance(0)
    expect(calls).toHaveLength(2)                 // no automatic retry

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    await advance(0)
    expect(calls).toHaveLength(3)
    expect(calls[2].opts.cursor).toBe('c1')
    await act(async () => { calls[2].resolve({ ...result(Array.from({ length: 30 }, (_, i) => `f-${i}`)), nextCursor: 'c2' }) })
    await advance(0)
    expect(screen.queryByRole('button', { name: 'Retry' })).toBeNull()
    expect(search().get('pages')).toBe('2')
    scroller.scrollTop = 60 * 44 - 400
    fireEvent.scroll(scroller)
    await advance(0)
    expect(calls).toHaveLength(4)
    expect(calls[3].opts.cursor).toBe('c2')
  })

  it('typing a character and deleting it again keeps the automatic request count', async () => {
    await setup(saved)
    await advance(300)
    await answerAll(empty)
    expect(calls).toHaveLength(4)
    expect(keepScanning()).toBeTruthy()
    type(`${DEFAULT} `)
    await advance(100)
    type(DEFAULT)
    await advance(300)
    await answerAll(empty)
    expect(calls).toHaveLength(4)
    expect(keepScanning()).toBeTruthy()
  })

  it('creating a stream keeps speed, unmatched, tab, example and pages, not sol', async () => {
    const sol = encodeURIComponent('match created >> paid')
    await setup(null, `/streams/new?entityType=order&sol=${sol}&speed=2&unmatched=true&tab=barcode&example=e2&pages=3`)
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'Order flow' } })
    fireEvent.change(screen.getByLabelText('Id'), { target: { value: 'order-flow' } })
    expect(text()).toBe('match created >> paid')
    await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Save' })) })
    expect(navigate).toHaveBeenCalledTimes(1)
    const opts = navigate.mock.calls[0][0] as { href: string; replace: boolean }
    expect(opts.replace).toBe(true)
    const href = new URL(opts.href, 'http://x')
    expect(href.pathname).toBe('/streams/order-flow/edit')
    expect(Object.fromEntries(href.searchParams)).toEqual(
      { speed: '2', unmatched: 'true', tab: 'barcode', example: 'e2', pages: '3' })
  })

  it('leaving within the debounce still writes the last edit to the URL', async () => {
    await setup(saved)
    type('match created >> paid')
    await advance(100)
    expect(search().has('sol')).toBe(false)
    cleanup()
    expect(search().get('sol')).toBe('match created >> paid')
  })

  it('pagehide within the debounce writes the last edit to the URL', async () => {
    await setup(saved)
    type('match created >> paid')
    await advance(100)
    act(() => { window.dispatchEvent(new Event('pagehide')) })
    expect(search().get('sol')).toBe('match created >> paid')
  })

  it('Ctrl-Enter on an unchanged query reloads it from page 1', async () => {
    await setup(saved)
    await advance(300)
    await act(async () => { calls[0].resolve({ ...result(), nextCursor: 'c1' }) })
    await advance(0)
    await act(async () => { calls[1].resolve(result(['e-2'])) })
    expect(search().get('pages')).toBe('2')
    // the editor's own Mod-Enter binding (jsdom's synthetic keydown doesn't reach CodeMirror's keymap)
    act(() => { runScopeHandlers(view(), new KeyboardEvent('keydown', { key: 'Enter', ctrlKey: true }), 'editor') })
    await advance(0)
    expect(calls).toHaveLength(3)
    expect(calls[2].query).toBe(DEFAULT)
    expect(calls[2].opts.cursor ?? null).toBeNull()
    await act(async () => { calls[2].resolve(result(['e-1'])) })
    expect(search().has('pages')).toBe(false)
  })

  it('speed and tab live in the URL', async () => {
    await setup(saved, '/streams/orders/edit?speed=5&tab=barcode')
    expect((screen.getByRole('combobox', { name: /Speed/ }) as HTMLSelectElement).value).toBe('5')
    await advance(300)
    expect(calls[0].opts).toMatchObject({ speed: 5 })
    fireEvent.change(screen.getByRole('combobox', { name: /Speed/ }), { target: { value: '2' } })
    expect(search().get('speed')).toBe('2')
    fireEvent.click(screen.getByRole('tab', { name: 'Examples' }))
    expect(search().has('tab')).toBe(false)
  })

  it('keeps the previous examples dimmed and shows a parse error with its line and column', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    expect(screen.getByTestId('sequence-root').getAttribute('data-dimmed')).toBe('false')
    type('match created >>\n  >> paid')
    await advance(300)
    await act(async () => {
      calls[1].reject(new ApiProblem(400, { detail: 'Expected a pattern element', errorCode: 'ERR_SOL_PARSE', position: 19 }))
    })
    expect(screen.getByTestId('sequence-root').getAttribute('data-dimmed')).toBe('true')
    expect(screen.getAllByRole('list', { name: 'Sequence elements' })).toHaveLength(1)
    const banner = screen.getByTestId('sol-error')
    expect(banner.textContent).toContain('2:3')
    expect(banner.textContent).toContain('Expected a pattern element')
  })

  it('cuts the gap from the model panel by naming it and setting its pace, then previews again', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    fireEvent.click(screen.getByRole('button', { name: 'Cut gap 1' }))
    expect(text()).toContain('Gap1()*')
    expect(text()).toContain('set Gap1.pace = 0s')
    await advance(300)
    expect(calls).toHaveLength(2)
    expect(calls[1].query).toBe(text())
  })

  it('saves a new stream with POST', async () => {
    await setup()
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'Order flow' } })
    fireEvent.change(screen.getByLabelText('Id'), { target: { value: 'order-flow' } })
    await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Save' })) })
    expect(streamsApi.create).toHaveBeenCalledWith(
      { id: 'order-flow', name: 'Order flow', entityType: 'order', sol: DEFAULT, solOutput: 'events', output: 'events' })
  })

  it('saves an existing stream with PUT and no id', async () => {
    await setup(saved)
    expect(screen.queryByLabelText('Id')).toBeNull()
    await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Save' })) })
    expect(streamsApi.update).toHaveBeenCalledWith('orders',
      { name: 'Orders', entityType: 'order', sol: DEFAULT, solOutput: 'events', output: 'events' })
  })

  it.each(['Order', '-x', 'a b', 'a/b', '1flow', 'a.b'])('disables Save for the invalid id %j', async (id) => {
    await setup()
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'Order flow' } })
    fireEvent.change(screen.getByLabelText('Id'), { target: { value: id } })
    expect((screen.getByRole('button', { name: 'Save' }) as HTMLButtonElement).disabled).toBe(true)
    expect(screen.getByText('Start with a letter; use lowercase letters, digits, _ -')).toBeTruthy()
  })

  it('enables Save for the valid id flow-1', async () => {
    await setup()
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'Order flow' } })
    fireEvent.change(screen.getByLabelText('Id'), { target: { value: 'flow-1' } })
    expect((screen.getByRole('button', { name: 'Save' }) as HTMLButtonElement).disabled).toBe(false)
    expect(screen.queryByText('Start with a letter; use lowercase letters, digits, _ -')).toBeNull()
  })

  it('keeps a stored state output when saving an existing stream', async () => {
    await setup({ ...saved, output: 'state', stateFold: 'merge_patch', solOutput: 'annotated', responseFormat: 'portrait' })
    await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Save' })) })
    expect(streamsApi.update).toHaveBeenCalledWith('orders', {
      name: 'Orders', entityType: 'order', sol: DEFAULT, solOutput: 'annotated', output: 'state',
      stateFold: 'merge_patch', responseFormat: 'portrait',
    })
  })

  it.each([
    ['Scale…', 'Scale by'],
    ['Cap…', 'Cap at'],
  ])('the gap row %s opens the timing panel on %s', async (button, rule) => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    fireEvent.click(screen.getByRole('button', { name: `${button} gap 1` }))
    expect((screen.getByLabelText(rule) as HTMLInputElement).checked).toBe(true)
  })

  it('disables Replay to topic for a new stream and while the text differs from the saved SOL', async () => {
    await setup()
    const replay = () => screen.getByRole('button', { name: 'Replay to topic' }) as HTMLButtonElement
    expect(replay().disabled).toBe(true)
    expect(screen.getByText('Save the stream to replay it')).toBeTruthy()
    cleanup()
    await setup(saved)
    expect(replay().disabled).toBe(false)
    type(DEFAULT + '\nfilter SEQ.entity_id != \'x\'')
    expect(replay().disabled).toBe(true)
    expect(screen.getByText('Save the stream to replay it')).toBeTruthy()
    type(DEFAULT)
    expect(replay().disabled).toBe(false)
  })

  it('excludes an entity from the row menu', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    const list = screen.getByRole('list', { name: 'Sequence elements' })
    const row = within(list).getByRole('button', { name: 'entity e-1' })
    fireEvent.keyDown(row, { key: 'Enter' })
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Exclude this entity/ })) })
    expect(text()).toBe(`${DEFAULT}\nfilter SEQ.entity_id != 'e-1'`)
  })

  it('selectingARowShowsItsSession', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result(['e1', 'e2'])) })
    expect(screen.getByText('e1 · how it replays')).toBeTruthy()
    const list = screen.getByRole('list', { name: 'Sequence elements' })
    fireEvent.click(within(list).getByRole('button', { name: 'entity e2' }))
    expect(screen.getByText('e2 · how it replays')).toBeTruthy()
  })

  it('shows the empty text when the window has no sequences', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result([])) })
    // the example list and the sequence model panel both say it
    expect(screen.getAllByText('No sequences in this window')).toHaveLength(2)
  })
})

/** A result for `query` whose model offsets are read from the query (created, the gap, paid). */
const resultFor = (query: string, entityIds: string[] = ['e-1']): SolBatchResult => {
  const r = result(entityIds)
  const at = (needle: string) => query.indexOf(needle)
  r.model = model().map((m) => m.kind === 'tag' && m.label === 'created' ? { ...m, sourceStart: at('created'), sourceEnd: at('created') + 7 }
    : m.kind === 'gap' ? { ...m, sourceStart: at('*'), sourceEnd: at('*') + 1 }
    : m.kind === 'tag' && m.label === 'paid' ? { ...m, sourceStart: at('paid'), sourceEnd: at('paid') + 4 } : m)
  return r
}

const listButton = (name: string | RegExp) =>
  within(screen.getByRole('list', { name: 'Sequence elements', hidden: true })).getByRole('button', { name, hidden: true })

async function openRowMenu(entityId = 'e-1') {
  fireEvent.keyDown(listButton(`entity ${entityId}`), { key: 'Enter' })
  await advance(0)
}

describe('StreamEditor final fixes', () => {
  it('I1: closes an open menu and clears the selection when a new result arrives', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    fireEvent.click(listButton('entity e-1'))
    expect(listButton('entity e-1').getAttribute('aria-current')).toBe('true')
    await openRowMenu()
    expect(screen.getByRole('menuitem', { name: /Exclude this entity/ })).toBeTruthy()
    type(DEFAULT + ' ')
    await advance(300)
    await act(async () => { calls[1].resolve(result(['e-2'])) })
    await advance(0)
    expect(screen.queryByRole('menuitem', { name: /Exclude this entity/ })).toBeNull()
    expect(listButton('entity e-2').getAttribute('aria-current')).toBeNull()
  })

  it('I2: Escape and a pick return focus to the element the menu was opened from', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    listButton('entity e-1').focus()
    await openRowMenu()
    fireEvent.keyDown(screen.getByRole('menu'), { key: 'Escape' })
    await advance(0)
    expect(screen.queryByRole('menu')).toBeNull()
    expect(document.activeElement).toBe(listButton('entity e-1'))
    await openRowMenu()
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Exclude this entity/ })) })
    await advance(0)
    expect(document.activeElement).toBe(listButton('entity e-1'))
  })

  it('I2: the native contextmenu on a list button is prevented and opens the app menu', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    const notPrevented = fireEvent.contextMenu(listButton('entity e-1'))
    expect(notPrevented).toBe(false)
    await advance(0)
    expect(screen.getByRole('menuitem', { name: /Exclude this entity/ })).toBeTruthy()
  })

  it('I2: the timing panel takes focus, and returns it on Cancel and on Escape', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    const cap = screen.getByRole('button', { name: 'Cap… gap 1' })
    cap.focus()
    fireEvent.click(cap)
    const panel = screen.getByRole('group', { name: /^Timing / })
    expect(panel.contains(document.activeElement)).toBe(true)
    expect((document.activeElement as HTMLInputElement).checked).toBe(true)
    fireEvent.click(within(panel).getByRole('button', { name: 'Cancel' }))
    await advance(0)
    expect(screen.queryByRole('group', { name: /^Timing / })).toBeNull()
    expect(document.activeElement).toBe(screen.getByRole('button', { name: 'Cap… gap 1' }))
    fireEvent.click(screen.getByRole('button', { name: 'Cap… gap 1' }))
    fireEvent.keyDown(document.activeElement as HTMLElement, { key: 'Escape' })
    expect(screen.queryByRole('group', { name: /^Timing / })).toBeNull()
  })

  it('I2: Timing picked from the menu takes focus, and Escape there returns it to the element', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    const chip = () => listButton(/^x, step 2 of 3/)
    chip().focus()
    fireEvent.keyDown(chip(), { key: 'Enter' })
    await advance(0)
    const item = screen.getByRole('menuitem', { name: /Timing for x/ })
    item.focus()
    await act(async () => { fireEvent.keyDown(item, { key: 'Enter' }) })
    await advance(0)
    const panel = screen.getByRole('group', { name: /^Timing / })
    expect(panel.contains(document.activeElement)).toBe(true)
    fireEvent.keyDown(document.activeElement as HTMLElement, { key: 'Escape' })
    await advance(0)
    expect(screen.queryByRole('group', { name: /^Timing / })).toBeNull()
    expect(document.activeElement).toBe(chip())
  })

  it('I3: Open entity opens the entity page in a new tab and keeps the draft', async () => {
    const open = vi.spyOn(window, 'open').mockReturnValue(null)
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    await openRowMenu()
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Open entity/ })) })
    expect(open).toHaveBeenCalledWith('/entities/order/e-1', '_blank', 'noopener')
    expect(navigate).not.toHaveBeenCalled()
    expect(text()).toBe(DEFAULT)
  })

  it('I4: a stream bound to one entity says so and replays only that entity', async () => {
    await setup({ ...saved, entityId: 'e-1' })
    await advance(300)
    await act(async () => { calls[0].resolve(result(['e-1', 'e-2'])) })
    expect(screen.getByText('Bound to entity e-1 — the replay sends only this entity')).toBeTruthy()
    await openRowMenu('e-2')
    const other = screen.getByRole('menuitem', { name: /Replay just this entity/ })
    expect(other.getAttribute('aria-disabled')).toBe('true')
    expect(other.textContent).toContain('This stream replays only entity e-1')
    fireEvent.keyDown(screen.getByRole('menu'), { key: 'Escape' })
    await advance(0)
    await openRowMenu('e-1')
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Replay just this entity/ })) })
    expect((screen.getByLabelText('Entity id') as HTMLInputElement).value).toBe('e-1')
    expect((screen.getByLabelText('Entity id') as HTMLInputElement).readOnly).toBe(true)
  })

  it('M1: the replay dialog starts at the footer speed', async () => {
    await setup(saved)
    vi.spyOn(streamsApi, 'estimate').mockReturnValue(new Promise(() => {}))
    fireEvent.change(screen.getByRole('combobox', { name: /^Speed/ }), { target: { value: '5' } })
    fireEvent.click(screen.getByRole('button', { name: 'Replay to topic' }))
    const dialog = screen.getByRole('dialog', { name: /Replay Orders to topic/ })
    expect((within(dialog).getByLabelText('Speed') as HTMLSelectElement).value).toBe('5')
  })

  it('M2: Save is refused while the current text fails to parse, not while a run is pending', async () => {
    await setup(saved)
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    const save = () => screen.getByRole('button', { name: 'Save' }) as HTMLButtonElement
    type('match created >>')
    expect(save().disabled).toBe(false)
    await advance(300)
    await act(async () => {
      calls[1].reject(new ApiProblem(400, { detail: 'Expected a pattern element', errorCode: 'ERR_SOL_PARSE', position: 16 }))
    })
    expect(save().disabled).toBe(true)
    expect(save().title).toBe('Expected a pattern element')
    type('match created >> paid')
    expect(save().disabled).toBe(false)
  })

  it('M4: an open timing panel follows its element to the newest result', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    fireEvent.click(screen.getByRole('button', { name: 'Cap… gap 1' }))
    const shifted = 'match   created >> * >> paid\nfilter MATCHED'
    type(shifted)
    await advance(300)
    await act(async () => { calls[1].resolve(resultFor(shifted)) })
    const panel = screen.getByRole('group', { name: /^Timing / })
    expect(within(panel).queryByRole('alert')).toBeNull()
    fireEvent.click(within(panel).getByRole('button', { name: 'Apply' }))
    expect(text()).toContain('match   created >> Gap1()* >> paid')
    expect(text()).toContain('set Gap1.pace = least(Gap1.dt, 2s)')
  })

  it('M4: an open timing panel closes when its element is gone from the newest result', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    fireEvent.click(screen.getByRole('button', { name: 'Cap… gap 1' }))
    type('match created >> paid\nfilter MATCHED')
    await advance(300)
    const r = result()
    r.model = r.model.filter((m) => m.kind !== 'gap')
    await act(async () => { calls[1].resolve(r) })
    expect(screen.queryByRole('group', { name: /^Timing / })).toBeNull()
  })
})

describe('StreamEditor result tabs', () => {
  const lists = () => screen.getAllByRole('list', { name: 'Sequence elements', hidden: true })

  it('barcodeTabShowsTheSameExamples', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    expect(screen.getByRole('tab', { name: 'Examples' }).getAttribute('aria-selected')).toBe('true')
    fireEvent.click(screen.getByRole('tab', { name: 'Barcode' }))
    expect(lists()).toHaveLength(1)
    expect(listButton('entity e-1')).toBeTruthy()
  })

  it('recordedToggleRedrawsRows', async () => {
    await setup()
    await advance(300)
    const r = result()
    r.examples[0].recorded = recordedOf(['created', 'dropped', 'x', 'paid'])
    r.examples[0].sources = [0, 2, 3]
    await act(async () => { calls[0].resolve(r) })
    expect(screen.queryByRole('button', { name: /^dropped,/, hidden: true })).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Recorded' }))
    expect(listButton(/^dropped, step 2 of 4.*removed by the query/)).toBeTruthy()
  })

  it('showInBarcodeHighlightsTheGap', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(resultFor(DEFAULT)) })
    fireEvent.keyDown(listButton(/^gap/), { key: 'Enter' })
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Show its events in Barcode/ })) })
    await advance(0)
    expect(screen.getByRole('tab', { name: 'Barcode' }).getAttribute('aria-selected')).toBe('true')
    expect(screen.getByTestId('sequence-root').getAttribute('data-highlight')).toBe('1')
    const steps = within(screen.getByRole('list', { name: 'Sequence model' }))
    expect(steps.getAllByRole('button', { pressed: true }).map((b) => b.textContent)).toEqual(['Unnamed'])
  })

  const step = (name: string) => within(screen.getByRole('list', { name: 'Sequence model' })).getByRole('button', { name })
  const drawn = (root = 'sequence-root') => screen.getByTestId(root).getAttribute('data-highlight')

  it('aStepHighlightShowsInEveryTabAndBothViews', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(resultFor(DEFAULT)) })
    expect(drawn()).toBeNull()
    fireEvent.click(step('created'))
    expect(drawn()).toBe('0')
    fireEvent.click(screen.getByRole('tab', { name: 'Barcode' }))
    expect(drawn()).toBe('0')
    fireEvent.click(screen.getByRole('tab', { name: 'Paths' }))
    expect(drawn('sunburst-root')).toBe('0')
    fireEvent.click(step('Suffix'))
    expect(drawn('sunburst-root')).toBe('suffix')
    fireEvent.click(screen.getByRole('tab', { name: 'Examples' }))
    fireEvent.click(screen.getByRole('button', { name: 'Recorded' }))
    expect(drawn()).toBe('suffix')
    fireEvent.click(step('Suffix'))
    expect(drawn()).toBeNull()
  })

  it.each(['query', 'speed'])('aStepHighlightSurvivesPagesWithoutRowsAndClearsOnAChangedQueryObject (%s)', async (change) => {
    const noRows = (totalSequences: number, nextCursor?: string): SolBatchResult =>
      ({ ...result([]), model: model(), totalSequences, nextCursor })
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(noRows(1000, 'c1')) })
    fireEvent.click(step('paid'))
    expect(drawn()).toBe('2')
    await advance(0)
    expect(calls[1].opts.cursor).toBe('c1')
    await act(async () => { calls[1].resolve(noRows(2000, 'c2')) })
    expect(drawn()).toBe('2')
    await advance(0)
    await act(async () => { calls[2].resolve({ ...result(['e-1']), totalSequences: 3000 }) })
    expect(listButton('entity e-1')).toBeTruthy()
    expect(drawn()).toBe('2')
    if (change === 'query') type('match created >> paid')
    else fireEvent.change(screen.getByRole('combobox', { name: 'Speed' }), { target: { value: '2' } })
    await advance(300)
    await act(async () => { calls[3].resolve(noRows(1000)) })
    expect(drawn()).toBeNull()
  })

  it('aStepHighlightSurvivesAnAppendedPageAndClearsOnANewResult', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve({ ...result(), nextCursor: 'c1' }) })
    fireEvent.click(step('paid'))
    await advance(0)
    await act(async () => { calls[1].resolve(result(['e-2'])) })
    expect(listButton('entity e-2')).toBeTruthy()
    expect(drawn()).toBe('2')
    type('match created >> paid')
    await advance(300)
    await act(async () => { calls[2].resolve(result(['e-3'])) })
    expect(listButton('entity e-3')).toBeTruthy()
    expect(drawn()).toBeNull()
  })

  it('switchingTheViewClearsTheSelectionAndKeepsTheHighlight', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(resultFor(DEFAULT)) })
    fireEvent.click(listButton(/^gap/))
    expect(listButton(/^gap/).getAttribute('aria-current')).toBe('true')
    const viewButton = (name: string) =>
      within(screen.getByRole('group', { name: 'Sequence view' })).getByRole('button', { name })
    fireEvent.click(viewButton('Recorded'))
    fireEvent.click(viewButton('Replayed'))
    expect(listButton(/^gap/).getAttribute('aria-current')).toBeNull()

    fireEvent.keyDown(listButton(/^gap/), { key: 'Enter' })
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Show its events in Barcode/ })) })
    await advance(0)
    expect(screen.getByTestId('sequence-root').getAttribute('data-highlight')).toBe('1')
    fireEvent.click(viewButton('Recorded'))
    expect(screen.getByTestId('sequence-root').getAttribute('data-highlight')).toBe('1')
    fireEvent.click(viewButton('Replayed'))
    expect(screen.getByTestId('sequence-root').getAttribute('data-highlight')).toBe('1')
  })
})

describe('StreamEditor follow-ups', () => {
  const viewGroup = () => screen.queryByRole('group', { name: 'Sequence view' })

  it('reClickingTheActiveTabKeepsTheHighlight', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(resultFor(DEFAULT)) })
    fireEvent.keyDown(listButton(/^gap/), { key: 'Enter' })
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Show its events in Barcode/ })) })
    await advance(0)
    expect(screen.getByTestId('sequence-root').getAttribute('data-highlight')).toBe('1')
    fireEvent.click(screen.getByRole('tab', { name: 'Barcode' }))
    expect(screen.getByTestId('sequence-root').getAttribute('data-highlight')).toBe('1')
  })

  it('anEmptyTreeOfMatchedSequencesSaysSoAndHidesTheViewToggle', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    expect(viewGroup()).not.toBeNull()
    fireEvent.click(screen.getByRole('tab', { name: 'Paths' }))
    expect(screen.getByText('Matched sequences have no pattern elements to chart')).toBeTruthy()
    expect(screen.queryByText('No sequence matched')).toBeNull()
    expect(viewGroup()).toBeNull()
    fireEvent.click(screen.getByRole('tab', { name: 'Examples' }))
    expect(viewGroup()).not.toBeNull()
  })

  it('anEmptyReplayedTreeKeepsTheToggleAndPointsToTheRecordedTree', async () => {
    await setup()
    await advance(300)
    const r = result()
    r.sunburst = {
      replayed: sunburstNode({ id: 0, count: 1, replayedMsSum: 0 }),
      recorded: sunburstNode({ id: 0, count: 1, children: [sunburstNode({ id: 1, name: 'created', kind: 'event', count: 1 })] }),
    }
    await act(async () => { calls[0].resolve(r) })
    fireEvent.click(screen.getByRole('tab', { name: 'Paths' }))
    expect(screen.getByText('Nothing to chart in the replayed sequences — switch to Recorded')).toBeTruthy()
    expect(viewGroup()).not.toBeNull()
    fireEvent.click(within(viewGroup()!).getByRole('button', { name: 'Recorded' }))
    expect(within(screen.getByRole('tree', { hidden: true })).getByRole('treeitem', { name: /^created/, hidden: true })).toBeTruthy()
  })

  it('anEmptyTreeWithNoMatchStillSaysNoSequenceMatched', async () => {
    await setup()
    await advance(300)
    const r = result()
    r.matchedSequences = 0
    await act(async () => { calls[0].resolve(r) })
    fireEvent.click(screen.getByRole('tab', { name: 'Paths' }))
    expect(screen.getByText('No sequence matched')).toBeTruthy()
  })

  it('theSessionPanelDefaultsToTheFirstExampleWithAReplayedRecord', async () => {
    await setup()
    await advance(300)
    const r = result(['e1', 'e2', 'e3'])
    r.examples[0].sources = [null, null, null]
    r.examples[1].sources = [null, 0, null]
    r.examples[1].recorded = recordedOf(['x'])
    r.examples[2].sources = [0, 1, 2]
    await act(async () => { calls[0].resolve(r) })
    expect(screen.getByText('e2 · how it replays')).toBeTruthy()
  })
})

describe('StreamEditor sunburst tab', () => {
  /** root > home (event, e-2's path) and created > gap > paid (e-1's path). */
  const withTrees = (query: string): SolBatchResult => {
    const r = resultFor(query, ['e-1', 'e-2'])
    const tree = () => sunburstNode({
      id: 0, count: 2, originalMsSum: 2000, replayedMsSum: 2000, children: [
        sunburstNode({ id: 1, name: 'home', kind: 'event', count: 1 }),
        sunburstNode({ id: 2, name: 'created', kind: 'tag', element: 0, count: 1, children: [
          sunburstNode({ id: 3, name: '⋯', kind: 'gap', element: 1, count: 1, children: [
            sunburstNode({ id: 4, name: 'paid', kind: 'tag', element: 2, count: 1 })] })] }),
      ],
    })
    r.sunburst = { replayed: tree(), recorded: tree() }
    r.examples[0].pathNodes = [2, 3, 4]
    r.examples[0].recordedPathNodes = [2, 3, 4]
    r.examples[1].pathNodes = [1]
    r.examples[1].recordedPathNodes = [1]
    return r
  }
  const firstButton = (name: RegExp) =>
    within(screen.getByRole('list', { name: 'Sequence elements', hidden: true })).getAllByRole('button', { name, hidden: true })[0]
  const treeItem = (name: RegExp) => within(screen.getByRole('tree', { hidden: true })).getByRole('treeitem', { name, hidden: true })

  async function open(tab: 'Paths' | 'Examples' = 'Paths') {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(withTrees(DEFAULT)) })
    if (tab === 'Paths') fireEvent.click(screen.getByRole('tab', { name: 'Paths' }))
  }
  const pick = async (name: RegExp) => {
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name })) })
    await advance(0)
  }

  it('offers no recipe to save after an edit from the Paths menu', async () => {
    await open()
    treeItem(/^paid/).focus()
    fireEvent.keyDown(treeItem(/^paid/), { key: 'Enter' })
    await pick(/Keep only this path/)
    expect(text()).not.toBe(DEFAULT)
    expect(screen.queryByRole('button', { name: 'Save as recipe…' })).toBeNull()
  })

  it('keepOnlyPathWritesTheMatch', async () => {
    await open()
    treeItem(/^paid/).focus()
    fireEvent.keyDown(treeItem(/^paid/), { key: 'Enter' })
    await pick(/Keep only this path/)
    expect(text()).toBe('match start >> created >> * >> paid\nfilter MATCHED')
  })

  it('showInExamplesFiltersRowsWithBanner', async () => {
    await open()
    treeItem(/^home/).focus()
    fireEvent.keyDown(treeItem(/^home/), { key: 'Enter' })
    await pick(/Show these 1 in Examples/)
    expect(screen.getByRole('tab', { name: 'Examples' }).getAttribute('aria-selected')).toBe('true')
    expect(screen.getByTestId('example-filter').textContent).toBe('1 of 2 examples pass through home · Show all')
    expect(screen.queryByRole('button', { name: 'entity e-1', hidden: true })).toBeNull()
    expect(listButton('entity e-2')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Show all' }))
    expect(screen.queryByTestId('example-filter')).toBeNull()
    expect(listButton('entity e-1')).toBeTruthy()
    expect(listButton('entity e-2')).toBeTruthy()
  })

  it('aSelectionStaysOnItsEntityWhenThePathFilterGoes', async () => {
    await open()
    treeItem(/^home/).focus()
    fireEvent.keyDown(treeItem(/^home/), { key: 'Enter' })
    await pick(/Show these 1 in Examples/)
    // e-2 is laid as row 0 under the filter, as row 1 without it
    fireEvent.click(listButton('entity e-2'))
    expect(listButton('entity e-2').getAttribute('aria-current')).toBe('true')
    fireEvent.click(screen.getByRole('button', { name: 'Show all' }))
    expect(listButton('entity e-2').getAttribute('aria-current')).toBe('true')
    expect(listButton('entity e-1').getAttribute('aria-current')).toBeNull()
  })

  it('showInExamplesKeepsItsFilterAcrossAppendedPages', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve({ ...withTrees(DEFAULT), nextCursor: 'c1' }) })
    fireEvent.click(screen.getByRole('tab', { name: 'Paths' }))
    treeItem(/^home/).focus()
    fireEvent.keyDown(treeItem(/^home/), { key: 'Enter' })
    await pick(/Show these 1 in Examples/)
    // one filtered row: the end is in view, so the next page loads
    await advance(0)
    expect(calls).toHaveLength(2)
    const next = withTrees(DEFAULT)
    next.examples = [{ ...next.examples[1], entityId: 'e-3' }]
    next.sunburst.replayed.children.push(sunburstNode({ id: 5, name: 'search', kind: 'event', count: 1 }))
    next.nextCursor = 'c2'
    await act(async () => { calls[1].resolve(next) })
    expect(screen.getByTestId('example-filter').textContent).toBe('2 of 3 examples pass through home · Show all')
    expect(listButton('entity e-3')).toBeTruthy()
    // a page whose tree no longer has the path clears the filter
    await advance(0)
    const gone = withTrees(DEFAULT)
    gone.examples = [{ ...gone.examples[0], entityId: 'e-4' }]
    gone.sunburst.replayed.children = gone.sunburst.replayed.children.filter((c) => c.name !== 'home')
    await act(async () => { calls[2].resolve(gone) })
    expect(screen.queryByTestId('example-filter')).toBeNull()
  })

  it('showInSunburstSelectsTheNodeAndFocusesIt', async () => {
    await open('Examples')
    fireEvent.click(within(screen.getByRole('list', { name: 'Sequence model' })).getByRole('button', { name: 'created' }))
    fireEvent.keyDown(firstButton(/^paid/), { key: 'Enter' })
    await pick(/Show in Paths/)
    // the highlight goes, so the selected node isn't faded
    expect(screen.getByTestId('sunburst-root').getAttribute('data-highlight')).toBeNull()
    expect(screen.getByRole('tab', { name: 'Paths' }).getAttribute('aria-selected')).toBe('true')
    expect(treeItem(/^paid/).getAttribute('aria-selected')).toBe('true')
    expect(document.activeElement).toBe(treeItem(/^paid/))
  })

  it.each([['tree', true], ['radial', false]] as const)('showInPathsRevealsADeepNode in %s (p1 still drawn: %s)', async (chart, p1Drawn) => {
    await setup(null, chart === 'radial' ? '/streams/new?entityType=order&chart=radial' : undefined)
    await advance(300)
    const r = resultFor(DEFAULT, ['e-1'])
    const ex = r.examples[0]
    const prefix = Array.from({ length: 9 }, (_, i) => `p${i + 1}`)
    ex.events = [...prefix, 'created', 'x', 'paid']
    ex.segments = [{ ...seg('prefix', null, null, 0, 9) }, seg('tag', 'created', 0, 9, 10), seg('gap', null, 1, 10, 11), seg('tag', 'paid', 2, 11, 12)]
    // root > p1 > … > p9 > created (depth 10) > gap > paid (depth 12)
    const names = [...prefix, 'created', '⋯', 'paid']
    let node = sunburstNode({ id: 12, name: 'paid', kind: 'tag', element: 2, count: 1 })
    for (let id = 11; id >= 1; id--) {
      const name = names[id - 1]
      const kind = id <= 9 ? 'event' : id === 10 ? 'tag' : 'gap'
      node = sunburstNode({ id, name, kind, element: id === 10 ? 0 : id === 11 ? 1 : null, count: 1, children: [node] })
    }
    const tree = () => sunburstNode({ id: 0, count: 1, children: [structuredClone(node)] })
    r.sunburst = { replayed: tree(), recorded: tree() }
    ex.pathNodes = names.map((_, i) => i + 1)
    await act(async () => { calls[0].resolve(r) })
    fireEvent.keyDown(firstButton(/^created/), { key: 'Enter' })
    await pick(/Show in Paths/)
    expect(treeItem(/^created/).getAttribute('aria-selected')).toBe('true')
    expect(document.activeElement).toBe(treeItem(/^created/))
    // the tree draws 12 levels and keeps the root in view; the radial chart zooms toward the node
    expect(within(screen.getByRole('tree', { hidden: true })).queryAllByRole('treeitem', { name: /^p1 · /, hidden: true })).toHaveLength(p1Drawn ? 1 : 0)
  })

  it('showInSunburstFallsBackToTheKeptAncestorOfAPrunedNode', async () => {
    await setup()
    await advance(300)
    const r = withTrees(DEFAULT)
    // the server pruned gap > paid: e-1's path stops at created
    r.sunburst.replayed.children[1].children = []
    r.examples[0].pathNodes = [2]
    await act(async () => { calls[0].resolve(r) })
    fireEvent.keyDown(firstButton(/^paid/), { key: 'Enter' })
    await pick(/Show in Paths/)
    expect(treeItem(/^created/).getAttribute('aria-selected')).toBe('true')
    expect(document.activeElement).toBe(treeItem(/^created/))
  })

  it('showInBarcodeMovesFocusIntoTheBarcodeList', async () => {
    await open('Examples')
    fireEvent.keyDown(firstButton(/^gap/), { key: 'Enter' })
    await pick(/Show its events in Barcode/)
    const list = screen.getByRole('list', { name: 'Sequence elements', hidden: true })
    expect(list.contains(document.activeElement)).toBe(true)
  })

  const barOfRow = (row: number, label: RegExp) => {
    const list = screen.getByRole('list', { name: 'Sequence elements', hidden: true })
    return Array.from(list.querySelectorAll<HTMLElement>(`button[data-row="${row}"]`)).find((b) => label.test(b.getAttribute('aria-label') ?? ''))!
  }

  it('showInSunburstResetsAZoomThatHidesTheNode', async () => {
    await open()
    treeItem(/^created/).focus()
    fireEvent.keyDown(treeItem(/^created/), { key: '+' })
    expect(screen.queryByRole('treeitem', { name: /^home/, hidden: true })).toBeNull()
    fireEvent.click(screen.getByRole('tab', { name: 'Examples' }))
    const bar = Array.from(screen.getByRole('list', { name: 'Sequence elements', hidden: true }).querySelectorAll<HTMLElement>('button[data-key^="bar:1:"]'))[0]
    fireEvent.keyDown(bar, { key: 'Enter' })
    await pick(/Show in Paths/)
    expect(treeItem(/^home/).getAttribute('aria-selected')).toBe('true')
    expect(document.activeElement).toBe(treeItem(/^home/))
  })

  it('showInBarcodeFocusesTheFirstHighlightedItem', async () => {
    await open('Examples')
    fireEvent.keyDown(barOfRow(1, /^gap/) ?? firstButton(/^gap/), { key: 'Enter' })
    await pick(/Show its events in Barcode/)
    expect((document.activeElement as HTMLElement).getAttribute('data-key')).toBe('bar:0:1')
  })

  it('aNewResultResetsTheSunburstSelectionAndZoom', async () => {
    await open()
    treeItem(/^created/).focus()
    fireEvent.keyDown(treeItem(/^created/), { key: ' ' })
    expect(treeItem(/^created/).getAttribute('aria-selected')).toBe('true')
    fireEvent.keyDown(treeItem(/^created/), { key: '+' })
    expect(screen.queryByRole('treeitem', { name: /^home/, hidden: true })).toBeNull()
    const q = 'match created >> * >> paid\nfilter MATCHED\n'
    type(q)
    await advance(300)
    await act(async () => { calls[1].resolve(withTrees(q)) })
    expect(treeItem(/^home/)).toBeTruthy() // zoom back at the root
    expect(treeItem(/^created/).getAttribute('aria-selected')).toBe('false')
  })

  it('aNewResultClearsThePathFilter', async () => {
    await open()
    treeItem(/^home/).focus()
    fireEvent.keyDown(treeItem(/^home/), { key: 'Enter' })
    await pick(/Show these 1 in Examples/)
    expect(screen.getByTestId('example-filter')).toBeTruthy()
    const q = 'match created >> * >> paid\nfilter MATCHED\n'
    type(q)
    await advance(300)
    await act(async () => { calls[1].resolve(withTrees(q)) })
    expect(screen.queryByTestId('example-filter')).toBeNull()
    expect(listButton('entity e-1')).toBeTruthy()
  })

  it('aViewSwitchClearsThePathFilter', async () => {
    await open()
    treeItem(/^home/).focus()
    fireEvent.keyDown(treeItem(/^home/), { key: 'Enter' })
    await pick(/Show these 1 in Examples/)
    expect(screen.getByTestId('example-filter')).toBeTruthy()
    fireEvent.click(within(screen.getByRole('group', { name: 'Sequence view' })).getByRole('button', { name: 'Recorded' }))
    expect(screen.queryByTestId('example-filter')).toBeNull()
    expect(listButton('entity e-1')).toBeTruthy()
  })

  it('showInSunburstOnANodePastDepth12SelectsTheDeepestKeptAncestor', async () => {
    await setup()
    await advance(300)
    const r = resultFor(DEFAULT, ['e-1'])
    const ex = r.examples[0]
    // 12 prefix events, then created, gap, paid: the server's path stops at depth 12 (the last prefix event).
    const prefix = Array.from({ length: 12 }, (_, i) => `p${i + 1}`)
    ex.events = [...prefix, 'created', 'x', 'paid']
    ex.segments = [seg('prefix', null, null, 0, 12), seg('tag', 'created', 0, 12, 13), seg('gap', null, 1, 13, 14), seg('tag', 'paid', 2, 14, 15)]
    let node = sunburstNode({ id: 12, name: 'p12', kind: 'event', count: 1 })
    for (let id = 11; id >= 1; id--) node = sunburstNode({ id, name: `p${id}`, kind: 'event', count: 1, children: [node] })
    const tree = () => sunburstNode({ id: 0, count: 1, children: [structuredClone(node)] })
    r.sunburst = { replayed: tree(), recorded: tree() }
    ex.pathNodes = prefix.map((_, i) => i + 1)
    await act(async () => { calls[0].resolve(r) })
    fireEvent.keyDown(firstButton(/^paid/), { key: 'Enter' })
    await pick(/Show in Paths/)
    expect(treeItem(/^p12 /).getAttribute('aria-selected')).toBe('true')
    expect(document.activeElement).toBe(treeItem(/^p12 /))
  })

  it('examplesRowsKeepTheirIdentityUntilTheFilterChanges', async () => {
    await open()
    treeItem(/^home/).focus()
    fireEvent.keyDown(treeItem(/^home/), { key: 'Enter' })
    await pick(/Show these 1 in Examples/)
    const filtered = seenRows.list[seenRows.list.length - 1]
    expect(filtered).toEqual([1])
    fireEvent.keyDown(listButton('entity e-2'), { key: 'Enter' })
    await advance(0)
    await act(async () => { fireEvent.keyDown(screen.getByRole('menu'), { key: 'Escape' }) })
    await advance(0)
    expect(seenRows.list[seenRows.list.length - 1]).toBe(filtered)
    fireEvent.click(screen.getByRole('button', { name: 'Show all' }))
    expect(seenRows.list[seenRows.list.length - 1]).toBeUndefined()
  })
})

describe('StreamEditor row layout', () => {
  /** Rows whose first tag follows ten prefix events (folded in `both`). */
  const prefixed = (entityIds: string[] = ['e-1', 'e-2']): SolBatchResult => {
    const r = resultFor(DEFAULT, entityIds)
    const pre = Array.from({ length: 10 }, (_, i) => `p${i}`)
    r.examples = r.examples.map((ex) => ({
      ...ex, events: [...pre, 'created', 'x', 'paid'],
      segments: [seg('prefix', null, null, 0, 10), seg('tag', 'created', 0, 10, 11), seg('gap', null, 1, 11, 12), seg('tag', 'paid', 2, 12, 13)],
    }))
    return r
  }
  const layoutGroup = () => screen.queryByRole('group', { name: 'Row layout' })
  const prefixFolds = () => screen.queryAllByRole('button', { name: /^folded prefix/, hidden: true })

  it('showsTheControlOnExamplesAndBarcodeOnly', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(prefixed()) })
    expect(layoutGroup()).toBeTruthy()
    fireEvent.click(screen.getByRole('tab', { name: 'Barcode' }))
    expect(layoutGroup()).toBeTruthy()
    fireEvent.click(screen.getByRole('tab', { name: 'Paths' }))
    expect(layoutGroup()).toBeNull()
  })

  it('choosingFullWritesLayoutAndUnfoldsRows', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(prefixed()) })
    expect(prefixFolds()).toHaveLength(2)
    expect(search().has('layout')).toBe(false)
    fireEvent.click(within(layoutGroup()!).getByRole('button', { name: 'Full' }))
    expect(search().get('layout')).toBe('full')
    expect(prefixFolds()).toHaveLength(0)
  })

  it('unfoldPrefixKeepsTheModeAndOpensEveryRowsPrefix', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(prefixed()) })
    fireEvent.keyDown(prefixFolds()[0], { key: 'Enter' })
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: 'Unfold prefix' })) })
    await advance(0)
    expect(prefixFolds()).toHaveLength(0)
    expect(search().has('layout')).toBe(false)
    expect(within(layoutGroup()!).getByRole('button', { name: 'Fold + align' }).getAttribute('aria-pressed')).toBe('true')
    expect(listButton(/^p0, step 1 of 13, entity e-2/)).toBeTruthy()
  })

  it('openEdgesResetOnANewQueryObject', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(prefixed()) })
    fireEvent.keyDown(prefixFolds()[0], { key: 'Enter' })
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: 'Unfold prefix' })) })
    await advance(0)
    expect(prefixFolds()).toHaveLength(0)
    type('match created >> paid')
    await advance(300)
    await act(async () => { calls[calls.length - 1].resolve(prefixed()) })
    expect(prefixFolds()).toHaveLength(2)
  })
})

describe('StreamEditor paths tab', () => {
  it('opensOnTheTreeAndRadialWritesChart', async () => {
    await setup()
    await advance(300)
    const r = resultFor(DEFAULT)
    const t = () => sunburstNode({ id: 0, count: 1, children: [sunburstNode({ id: 1, name: 'created', kind: 'tag', element: 0, count: 1 })] })
    r.sunburst = { replayed: t(), recorded: t() }
    await act(async () => { calls[0].resolve(r) })
    fireEvent.click(screen.getByRole('tab', { name: 'Paths' }))
    expect(search().get('tab')).toBe('paths')
    const group = screen.getByRole('group', { name: 'Chart' })
    expect(within(group).getByRole('button', { name: 'Tree' }).getAttribute('aria-pressed')).toBe('true')
    expect(screen.getByTestId('paths-tree-canvas')).toBeTruthy()
    fireEvent.click(within(group).getByRole('button', { name: 'Radial' }))
    expect(search().get('chart')).toBe('radial')
    expect(screen.getByTestId('sunburst-canvas')).toBeTruthy()
  })

  it('anOldSunburstLinkOpensPaths', async () => {
    await setup(null, '/streams/new?entityType=order&tab=sunburst')
    expect(screen.getByRole('tab', { name: 'Paths' }).getAttribute('aria-selected')).toBe('true')
  })
})

describe('StreamEditor split pieces', () => {
  /** `entityIds`' examples, each `n` pieces of created, x, paid (occurrence 0's segments only). */
  const split = (entityIds: string[], n: number): SolBatchResult => {
    const r = resultFor(DEFAULT, entityIds)
    r.examples = r.examples.map((ex) => ({
      ...ex,
      events: Array.from({ length: n }, () => ['created', 'x', 'paid']).flat(),
      pieces: Array.from({ length: n }, (_, i) => ({ from: i * 3, to: i * 3 + 3, fields: { split_index: i } })),
      fields: { split_count: n },
    }))
    return r
  }
  const splitGroup = () => screen.queryByRole('group', { name: 'Split' })
  const status = () => screen.getByTestId('preview-status').textContent ?? ''

  it('splitGroupOnlyWhenSomeExampleHasPieces', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(split(['e-1'], 1)) })
    expect(splitGroup()).toBeNull()
    expect(screen.getByRole('group', { name: 'Marks' })).toBeTruthy()
    type('match created >> paid')
    await advance(300)
    await act(async () => { calls[calls.length - 1].resolve(split(['e-1'], 3)) })
    expect(splitGroup()).toBeTruthy()
  })

  it('splitDisabledInRecordedView', async () => {
    await setup(null, '/streams/new?entityType=order&split=rows')
    await advance(300)
    await act(async () => { calls[0].resolve(split(['e-1'], 3)) })
    expect(seenRows.last?.split).toBe('rows')
    fireEvent.click(screen.getByRole('button', { name: 'Recorded' }))
    const group = splitGroup()!
    expect(group.getAttribute('title')).toBe('Split pieces show in the Replayed view')
    expect((within(group).getByRole('button', { name: 'Rows' }) as HTMLButtonElement).disabled).toBe(true)
    expect(seenRows.last?.split).toBe('off')
    expect(status()).not.toContain('pieces of')
  })

  it('rowsModeCountLine', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(split(['e-1'], 3)) })
    expect(status()).not.toContain('pieces of')
    fireEvent.click(within(splitGroup()!).getByRole('button', { name: 'Rows' }))
    expect(search().get('split')).toBe('rows')
    expect(seenRows.last?.split).toBe('rows')
    expect(status()).toMatch(/^3 pieces of 1 entities · /)
  })

  it('marksBarsGoesToTheUrlAndTheCanvas', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(split(['e-1'], 1)) })
    expect(seenRows.last?.marks).toBe('markers')
    fireEvent.click(within(screen.getByRole('group', { name: 'Marks' })).getByRole('button', { name: 'Bars' }))
    expect(search().get('marks')).toBe('bars')
    expect(seenRows.last?.marks).toBe('bars')
  })

  it('aPieceRowsMenuTargetsItsOwnEntity', async () => {
    await setup(null, '/streams/new?entityType=order&split=rows')
    await advance(300)
    await act(async () => { calls[0].resolve(split(['e-1', 'e-2'], 3)) })
    // laid rows: e-1 pieces 1–3, e-2 pieces 1–3; e-2's second piece is laid row 4
    const row = listButton(/^entity e-2, piece 2 of 3/)
    expect(row.getAttribute('data-row')).toBe('4')
    fireEvent.click(row)
    expect(search().get('example')).toBe('e-2')
    fireEvent.keyDown(row, { key: 'Enter' })
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Exclude this entity/ })) })
    expect(text()).toBe(`${DEFAULT}\nfilter SEQ.entity_id != 'e-2'`)
  })

  it('splitRowsInTheUrlActsAsOffForAnUnsplitQuery', async () => {
    await setup(null, '/streams/new?entityType=order&split=rows')
    await advance(300)
    await act(async () => { calls[0].resolve(split(['e-1', 'e-2'], 1)) })
    expect(splitGroup()).toBeNull()
    // one row per example, no "piece 1 of 1"; the URL keeps the user's choice for a later split query
    expect(seenRows.last?.split).toBe('off')
    expect(listButton(/^entity e-2/).getAttribute('aria-label')).not.toContain('piece')
    expect(listButton(/^entity e-2/).getAttribute('data-row')).toBe('1')
    expect(search().get('split')).toBe('rows')
  })

  it('togglingTheViewOfAnUnsplitQueryDoesNotScrollToTheExample', async () => {
    const ids = Array.from({ length: 30 }, (_, i) => `e-${i}`)
    await setup(null, '/streams/new?entityType=order&example=e-20')
    await advance(300)
    await act(async () => { calls[0].resolve(split(ids, 1)) })
    await advance(0)
    const scroller = screen.getByTestId('sequence-scroll')
    expect(scroller.scrollTop).toBeGreaterThan(0)
    scroller.scrollTop = 0
    fireEvent.click(screen.getByRole('button', { name: 'Recorded' }))
    await advance(0)
    fireEvent.click(screen.getByRole('button', { name: 'Replayed' }))
    await advance(0)
    expect(scroller.scrollTop).toBe(0)
  })

  it('rowsModeShowInToleratesAnExampleWithoutPieces', async () => {
    await setup(null, '/streams/new?entityType=order&split=rows')
    await advance(300)
    const r = split(['e-1'], 3)
    // an older payload's example (no `pieces`) laid first, next to a split one
    const { pieces: _pieces, ...old } = resultFor(DEFAULT).examples[0]
    r.examples = [{ ...old, entityId: 'e-old' } as typeof r.examples[0], ...r.examples]
    await act(async () => { calls[0].resolve(r) })
    const gaps = within(screen.getByRole('list', { name: 'Sequence elements', hidden: true })).getAllByRole('button', { name: /^gap/, hidden: true })
    fireEvent.keyDown(gaps[0], { key: 'Enter' })
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Show its events in Barcode/ })) })
    await advance(0)
    expect(screen.getByRole('tab', { name: 'Barcode' }).getAttribute('aria-selected')).toBe('true')
    expect(screen.getByTestId('sequence-root').getAttribute('data-highlight')).toBe('1')
  })

  it('anExampleLinkScrollsToTheEntitysFirstPiece', async () => {
    const ids = Array.from({ length: 30 }, (_, i) => `e-${i}`)
    await setup(null, '/streams/new?entityType=order&split=rows&example=e-20')
    await advance(300)
    await act(async () => { calls[0].resolve(split(ids, 3)) })
    await advance(0)
    // e-20's first piece is laid row 60 (three pieces per entity); jsdom's viewport has no height, so scrolling it
    // into view puts the scroll offset at that row's bottom edge (row 20 in dividers mode, row 61 or 62 for a later piece)
    expect(screen.getByTestId('sequence-scroll').scrollTop).toBe(61 * ROW_H)
  })
})

describe('StreamEditor table tab', () => {
  interface GroupsCall { body: SolGroupsBody; signal: AbortSignal; resolve(r: SolGroupsResult): void; reject(e: unknown): void }
  let groupCalls: GroupsCall[]
  beforeEach(() => {
    groupCalls = []
    vi.spyOn(cassettesApi, 'solGroups').mockImplementation((_t, body, signal) =>
      new Promise<SolGroupsResult>((resolve, reject) => { groupCalls.push({ body, signal: signal!, resolve, reject }) }))
  })

  const answer = async (r: SolGroupsResult) => { await act(async () => { groupCalls.at(-1)!.resolve(r) }); await advance(0) }
  const busy = () => new ApiProblem(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE', detail: 'busy' })
  const refuse = async (e: unknown) => { await act(async () => { groupCalls.at(-1)!.reject(e) }); await advance(0) }
  const openTab = async (name: string) => { fireEvent.click(screen.getByRole('tab', { name })); await advance(0) }
  const picker = (name: string) => screen.getByRole('combobox', { name }) as HTMLSelectElement
  const options = (name: string) => [...picker(name).options].map((o) => o.textContent)
  const pick = async (name: string, value: string) => { fireEvent.change(picker(name), { target: { value } }); await advance(0) }
  const status = () => screen.getByTestId('groups-status').textContent
  const table = () => screen.getByTestId('group-table')
  const firstCells = () => within(table()).getAllByRole('rowheader').map((c) => c.textContent)

  /** The Table tab of the saved stream, with its preview answered. */
  async function openTable(path = '/streams/orders/edit?tab=table', preview: SolBatchResult = result()) {
    await setup(saved, path)
    await advance(300)
    await act(async () => { calls[0].resolve(preview) })
    await advance(0)
  }

  it('asks for groups only once the tab is open, and hides the other tabs controls', async () => {
    await setup(saved)
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
    await advance(0)
    expect(groupCalls).toHaveLength(0)
    await openTab('Table')
    expect(search().get('tab')).toBe('table')
    expect(groupCalls).toHaveLength(1)
    expect(groupCalls[0].body).toMatchObject({ query: DEFAULT, speed: 1, maxSequences: 500 })
    expect(groupCalls[0].body.groupBy).toBeUndefined()
    await answer(groupsResult())
    expect(firstCells()).toEqual(['All', 'pro', 'free', '(none)'])
    for (const name of ['Marks', 'Row layout', 'Sequence view']) expect(screen.queryByRole('group', { name })).toBeNull()
    expect(screen.queryByTestId('sequence-root')).toBeNull()
    expect(screen.queryByTestId('sunburst-root')).toBeNull()
    expect(screen.queryByRole('combobox', { name: 'Session' })).toBeNull()
    expect(screen.queryByTestId('preview-status')).toBeNull()
    expect(screen.queryByRole('checkbox', { name: 'Include unmatched' })).toBeNull()
    expect(picker('Speed').value).toBe('1')
    await openTab('Examples')
    expect(screen.getByTestId('sequence-root')).toBeTruthy()
    expect(screen.getByRole('group', { name: 'Row layout' })).toBeTruthy()
    expect(screen.getByTestId('preview-status')).toBeTruthy()
    expect(screen.queryByRole('combobox', { name: 'Group by' })).toBeNull()
  })

  it('sends the saved window and types', async () => {
    const source = { from: '2026-01-01T00:00:00Z', to: '2026-02-01T00:00:00Z', messageTypes: ['paid'] }
    await setup({ ...saved, source } as StreamDefinition, '/streams/orders/edit?tab=table&speed=2')
    await advance(0)
    expect(groupCalls[0].body).toMatchObject({ ...source, speed: 2 })
  })

  it('the pickers list the fields, show the server default and write the URL', async () => {
    await openTable()
    await answer(groupsResult({ fields: [
      { name: 'plan', kind: 'text' }, { name: 'amount', kind: 'number' }, { name: 'wait', kind: 'duration' }, { name: 'vip', kind: 'boolean' },
    ] }))
    expect(options('Group by')).toEqual(['plan', 'amount', 'wait', 'vip', 'Matched'])
    expect(picker('Group by').value).toBe('plan')
    expect(options('Measure')).toEqual(['None', 'amount', 'wait'])
    expect(search().has('group')).toBe(false)
    await pick('Group by', '#matched')
    expect(search().get('group')).toBe('#matched')
    expect(groupCalls.at(-1)!.body).toMatchObject({ groupBy: '#matched', maxSequences: 500 })
    expect(table().getAttribute('data-dimmed')).toBe('true')
    await answer(groupsResult({ groupBy: '#matched', groups: [groupRow(false, 290), groupRow(true, 210)] }))
    expect(firstCells()).toEqual(['All', 'no', 'yes'])
    expect(table().getAttribute('data-dimmed')).toBe('false')
    await pick('Measure', 'amount')
    expect(search().get('measure')).toBe('amount')
    expect(groupCalls.at(-1)!.body).toMatchObject({ groupBy: '#matched', measure: 'amount' })
    await pick('Measure', '')
    expect(search().has('measure')).toBe(false)
  })

  it('has no Matched group without a match, and falls back to what the server grouped by', async () => {
    await openTable('/streams/orders/edit?tab=table&group=%23matched')
    expect(picker('Group by').value).toBe('#matched')
    await answer(groupsResult({ hasMatch: false }))
    expect(options('Group by')).toEqual(['plan', 'amount'])
    expect(picker('Group by').value).toBe('plan')
  })

  it('a group the query no longer sets shows one (none) row and stays in the picker', async () => {
    await openTable('/streams/orders/edit?tab=table&group=tier&measure=price')
    expect(groupCalls[0].body).toMatchObject({ groupBy: 'tier', measure: 'price' })
    await answer(groupsResult({ groupBy: 'tier', measure: 'price', groups: [groupRow(null, 500, { matched: 210 })] }))
    expect(firstCells()).toEqual(['All', '(none)'])
    expect(options('Group by')).toEqual(['plan', 'amount', 'Matched', 'tier'])
    expect(picker('Group by').value).toBe('tier')
    expect(options('Measure')).toEqual(['None', 'amount', 'price'])
    expect(picker('Measure').value).toBe('price')
    expect(search().get('group')).toBe('tier')
    expect(screen.queryByRole('alert')).toBeNull()
  })

  it('says how to get a field when there is none', async () => {
    const text = 'To group by an event field, add for example: set plan = SEQ[0].plan'
    await openTable()
    expect(screen.queryByText(text)).toBeNull()
    await answer(groupsResult({ fields: [], groupBy: '#matched', groups: [groupRow(true, 500)] }))
    expect(screen.getByText(text)).toBeTruthy()
  })

  it.each<[string, Partial<SolGroupsResult>, string]>([
    ['plain', {}, 'Scanned 500 of 12,340 sequences, in ID order'],
    ['with every remark', { empty: 3, matchedFilterSkipped: true, restored: 1290 },
      'Scanned 500 of 12,340 sequences, in ID order · 3 left out by the query · includes 1,290 sequences removed by filter MATCHED'],
    ['a skipped filter that removes nothing', { matchedFilterSkipped: true }, 'Scanned 500 of 12,340 sequences, in ID order'],
    ['one restored piece', { unit: 'piece', matchedFilterSkipped: true, restored: 1 },
      'Scanned 500 of 12,340 sequences, in ID order · includes 1 piece removed by filter MATCHED'],
    ['the piece limit', { unit: 'piece', unitLimitReached: true },
      'Scanned 500 of 12,340 sequences, in ID order · stopped early: too many pieces'],
    ['the sequence limit', { unitLimitReached: true },
      'Scanned 500 of 12,340 sequences, in ID order · stopped early: too many sequences'],
    ['5000 scanned by a short answer', { scanned: 5000 }, 'Scanned 5,000 of 12,340 sequences, in ID order'],
    ['all scanned', { scanned: 340, entityTotal: 340, hasMore: false }, 'Scanned 340 of 340 sequences, in ID order'],
    ['all 5000 scanned', { scanned: 5000, entityTotal: 5000, hasMore: false }, 'Scanned 5,000 of 5,000 sequences, in ID order'],
  ])('status line: %s', async (_, over, expected) => {
    await openTable()
    await answer(groupsResult(over))
    expect(status()).toBe(expected)
  })

  it('a first page past the unit limit shows an empty table and why, without an error', async () => {
    await openTable()
    const all = groupRow(null, 0, { medianOriginalMs: null, medianReplayedMs: null })
    await answer(groupsResult({ unit: 'piece', unitLimitReached: true, scanned: 0, fields: [], groupBy: '#matched', groups: [], all }))
    expect(within(table()).getAllByRole('row').map((r) => r.textContent)).toEqual([expect.stringContaining('Pieces'), 'All0————'])
    expect(status()).toBe('Scanned 0 of 12,340 sequences, in ID order · stopped early: too many pieces')
    expect(screen.queryByRole('button', { name: 'Scan 500 more' })).toBeNull()
    expect(screen.queryByTestId('groups-error')).toBeNull()
    // the fields weren't looked at, so there is nothing to advise
    expect(screen.queryByText(/^To group by an event field/)).toBeNull()
  })

  it('says limit reached after 5,000 were asked for', async () => {
    await openTable()
    for (let n = 500; n < 5000; n += 500) {
      await answer(groupsResult({ scanned: n }))
      fireEvent.click(screen.getByRole('button', { name: 'Scan 500 more' }))
      await advance(0)
    }
    await answer(groupsResult({ scanned: 4993 }))
    expect(status()).toBe('Scanned 4,993 of 12,340 sequences, in ID order · limit reached')
    expect(screen.queryByRole('button', { name: 'Scan 500 more' })).toBeNull()
  })

  it('scans 500 more; a failure keeps the table and offers Retry', async () => {
    await openTable()
    await answer(groupsResult())
    const button = screen.getByRole('button', { name: 'Scan 500 more' })
    button.focus()
    fireEvent.click(button)
    await advance(0)
    expect(groupCalls[1].body.maxSequences).toBe(1000)
    expect(table().getAttribute('data-dimmed')).toBe('true')
    // still there (and focusable) while it loads, but inert
    expect(screen.getByRole('button', { name: 'Scan 500 more' }).getAttribute('aria-disabled')).toBe('true')
    fireEvent.click(screen.getByRole('button', { name: 'Scan 500 more' }))
    await advance(0)
    expect(groupCalls).toHaveLength(2)
    await refuse(busy())
    expect(firstCells()).toEqual(['All', 'pro', 'free', '(none)'])
    expect(table().getAttribute('data-dimmed')).toBe('false')
    expect(status()).toBe('Scanned 500 of 12,340 sequences, in ID order')
    expect(screen.getByTestId('groups-error').textContent).toContain('busy')
    // the same element throughout, so focus stays on it
    expect(screen.queryByRole('button', { name: 'Scan 500 more' })).toBeNull()
    expect(screen.getByRole('button', { name: 'Retry' })).toBe(button)
    expect(document.activeElement).toBe(button)
    fireEvent.click(button)
    await advance(0)
    expect(screen.getByRole('button', { name: 'Retry' })).toBe(button)
    expect(button.getAttribute('aria-disabled')).toBe('true')
    expect(groupCalls[2].body.maxSequences).toBe(1000)
    await answer(groupsResult({ scanned: 1000 }))
    expect(screen.queryByTestId('groups-error')).toBeNull()
    expect(status()).toBe('Scanned 1,000 of 12,340 sequences, in ID order')
    expect(screen.getByRole('button', { name: 'Scan 500 more' })).toBe(button)
    expect(button.hasAttribute('aria-disabled')).toBe(false)
    expect(document.activeElement).toBe(button)
  })

  it.each([[true], [false]])('when nothing is left to scan, focus goes to the status line only if the button had it (%s)', async (focused) => {
    await openTable()
    await answer(groupsResult())
    const button = screen.getByRole('button', { name: 'Scan 500 more' })
    const other = picker('Measure')
    ;(focused ? button : other).focus()
    fireEvent.click(button)
    await advance(0)
    await answer(groupsResult({ scanned: 700, entityTotal: 700, hasMore: false }))
    expect(button.isConnected).toBe(false)
    expect(document.activeElement).toBe(focused ? screen.getByTestId('groups-live') : other)
  })

  it('one polite live region, there before the first answer, says the status and the errors', async () => {
    await openTable()
    const live = screen.getByTestId('groups-live')
    expect(live.getAttribute('role')).toBe('status')
    expect(live.getAttribute('aria-live')).toBe('polite')
    expect(live.textContent).toBe('')
    await answer(groupsResult())
    expect(live.textContent).toBe('Scanned 500 of 12,340 sequences, in ID order')
    fireEvent.click(screen.getByRole('button', { name: 'Scan 500 more' }))
    await advance(0)
    await refuse(busy())
    expect(screen.getByTestId('groups-live')).toBe(live)
    expect(live.textContent).toBe('Scanned 500 of 12,340 sequences, in ID order · busy')
    expect(live.querySelector('button')).toBeNull()
  })

  it('says next to the status line, outside the scrolling table, what sorting covers', async () => {
    const text = 'Sorting covers the 200 largest groups'
    await openTable()
    await answer(groupsResult())
    expect(screen.queryByText(text)).toBeNull()
    await pick('Measure', 'amount')
    await answer(groupsResult({ measure: 'amount', other: groupRow(null, 9), otherValues: 4 }))
    const note = screen.getByText(text)
    expect(table().contains(note)).toBe(false)
    expect(note.parentElement).toBe(screen.getByTestId('groups-live').parentElement)
  })

  it('Group by says Loading… until the server answers', async () => {
    await openTable()
    expect(options('Group by')).toEqual(['Loading…'])
    await answer(groupsResult({ fields: [], hasMatch: false, groupBy: null, groups: [] }))
    expect(options('Group by')).toEqual(['None'])
  })

  it('Group by says None after a first load that failed', async () => {
    await openTable()
    await refuse(busy())
    expect(options('Group by')).toEqual(['None'])
  })

  it('Group by says None over a blank query', async () => {
    await openTable()
    type(' ')
    await advance(300)
    expect(options('Group by')).toEqual(['None'])
  })

  it('a first load that fails says why and offers Retry', async () => {
    await openTable()
    expect(screen.getByRole('tabpanel', { name: 'Table' }).textContent).toContain('Loading table…')
    await refuse(busy())
    expect(screen.queryByTestId('group-table')).toBeNull()
    expect(screen.getByTestId('groups-error').textContent).toContain('busy')
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    await advance(0)
    expect(groupCalls).toHaveLength(2)
  })

  it('is dimmed from the first keystroke until the new text has its table, and asks after the debounce', async () => {
    await openTable()
    await answer(groupsResult())
    type('match created')
    expect(table().getAttribute('data-dimmed')).toBe('true')
    await advance(299)
    expect(groupCalls).toHaveLength(1)
    await advance(1)
    expect(groupCalls[1].body).toMatchObject({ query: 'match created', maxSequences: 500 })
    await refuse(new ApiProblem(400, { errorCode: 'ERR_SOL_PARSE', detail: 'bad', position: 6 }))
    expect(table().getAttribute('data-dimmed')).toBe('true')
    expect(firstCells()).toEqual(['All', 'pro', 'free', '(none)'])
  })

  it('Ctrl-Enter on an unchanged query reloads the table too', async () => {
    await openTable()
    await answer(groupsResult())
    act(() => { runScopeHandlers(view(), new KeyboardEvent('keydown', { key: 'Enter', ctrlKey: true }), 'editor') })
    await advance(0)
    expect(groupCalls).toHaveLength(2)
    expect(groupCalls[1].body).toEqual({ ...groupCalls[0].body, refresh: true })
  })

  it('a reload from Examples refreshes the table when it is next shown', async () => {
    await openTable()
    await answer(groupsResult())
    await openTab('Examples')
    act(() => { runScopeHandlers(view(), new KeyboardEvent('keydown', { key: 'Enter', ctrlKey: true }), 'editor') })
    await advance(0)
    expect(groupCalls).toHaveLength(1)
    await openTab('Table')
    expect(groupCalls).toHaveLength(2)
    expect(groupCalls[1].body.refresh).toBe(true)
    expect(table().getAttribute('data-dimmed')).toBe('true')
  })

  it('loads no preview page by itself; back on Examples a row-less page continues', async () => {
    await openTable(undefined, { ...result([]), nextCursor: 'c1' })
    await answer(groupsResult())
    await advance(1000)
    expect(calls).toHaveLength(1)
    await openTab('Examples')
    expect(calls).toHaveLength(2)
    expect(calls[1].opts.cursor).toBe('c1')
  })

  it('a link with pages=3 restores them once Examples opens, and keeps pages in the URL until then', async () => {
    await openTable('/streams/orders/edit?tab=table&pages=3', { ...result(), nextCursor: 'c1' })
    await advance(1000)
    expect(calls).toHaveLength(1)
    expect(search().get('pages')).toBe('3')
    await openTab('Examples')
    expect(calls).toHaveLength(2)
    await act(async () => { calls[1].resolve({ ...result(['e-2']), nextCursor: 'c2' }) })
    await advance(0)
    expect(calls).toHaveLength(3)
    await act(async () => { calls[2].resolve(result(['e-3'])) })
    await advance(0)
    expect(search().get('pages')).toBe('3')
  })

  it('opening Table during a restore stops it after the page in flight; coming back restores the rest', async () => {
    const thirty = (p: string) => result(Array.from({ length: 30 }, (_, i) => `${p}-${i}`))
    await setup(saved, '/streams/orders/edit?pages=4&example=d-1')
    await advance(300)
    await act(async () => { calls[0].resolve({ ...thirty('a'), nextCursor: 'c1' }) })
    await advance(0)
    expect(calls).toHaveLength(2)
    await openTab('Table')
    await act(async () => { calls[1].resolve({ ...thirty('b'), nextCursor: 'c2' }) })
    await advance(1000)
    expect(calls).toHaveLength(2)
    expect(search().get('pages')).toBe('4')
    expect(search().get('example')).toBe('d-1')
    await openTab('Examples')
    expect(calls).toHaveLength(3)
    expect(calls[2].opts.cursor).toBe('c2')
    await act(async () => { calls[2].resolve({ ...thirty('c'), nextCursor: 'c3' }) })
    await advance(0)
    await act(async () => { calls[3].resolve({ ...thirty('d'), nextCursor: 'c4' }) })
    await advance(1000)
    expect(calls).toHaveLength(4)
    expect(search().get('pages')).toBe('4')
    expect(search().get('example')).toBe('d-1')
  })

  it('a query edited on Table does not inherit the pages of the link', async () => {
    const thirty = result(Array.from({ length: 30 }, (_, i) => `e-${i}`))
    await openTable('/streams/orders/edit?tab=table&pages=3', { ...thirty, nextCursor: 'c1' })
    type('match created')
    await advance(300)
    await act(async () => { calls[1].resolve({ ...thirty, nextCursor: 'c1' }) })
    await advance(0)
    await openTab('Examples')
    expect(calls).toHaveLength(2)
    expect(search().has('pages')).toBe(false)
  })

  it('the model says what it covers, and its steps cannot be highlighted', async () => {
    await openTable(undefined, { ...result(), totalSequences: 1200 })
    expect(screen.getByTestId('model-extent').textContent).toContain('first 1,200 scanned')
    const step = screen.getByRole('button', { name: 'created' })
    expect(step.getAttribute('aria-disabled')).toBe('true')
    expect(document.getElementById(step.getAttribute('aria-describedby')!)!.textContent).toBe('The Table tab has no events to highlight')
    fireEvent.click(step)
    expect(step.getAttribute('aria-pressed')).toBe('false')
    await openTab('Examples')
    expect(screen.queryByTestId('model-extent')).toBeNull()
    expect(screen.getByRole('button', { name: 'created' }).hasAttribute('aria-disabled')).toBe(false)
  })
})

describe('StreamEditor parameters', () => {
  interface GroupsCall { body: SolGroupsBody; signal: AbortSignal; resolve(r: SolGroupsResult): void; reject(e: unknown): void }
  let groupCalls: GroupsCall[]
  beforeEach(() => {
    groupCalls = []
    vi.spyOn(cassettesApi, 'solGroups').mockImplementation((_t, body, signal) =>
      new Promise<SolGroupsResult>((resolve, reject) => { groupCalls.push({ body, signal: signal!, resolve, reject }) }))
  })

  const BODY = `\n${DEFAULT}\nset paid.pace = least(paid.dt, $cap)`
  const SOL = `param cap = 5min // the cap\nparam plan = 'pro'${BODY}`
  const CAP: SolParam = { name: 'cap', type: 'duration', default: '5min' }
  const PLAN: SolParam = { name: 'plan', type: 'string', default: 'pro' }
  const stream = { ...saved, sol: SOL }
  const problem = (params: SolParam[], detail = 'unknown parameter cap') =>
    new ApiProblem(400, { errorCode: 'ERR_SOL_PARAM', detail, param: 'cap', params })
  const input = (name: string) => screen.getByLabelText(name) as HTMLInputElement
  const change = (name: string, value: string) => fireEvent.change(input(name), { target: { value } })
  const button = (name: string) => screen.getByRole('button', { name }) as HTMLButtonElement
  const answer = async (params: SolParam[] = [CAP, PLAN], i = calls.length - 1) => {
    await act(async () => { calls[i].resolve({ ...result(), params }) })
    await advance(0)
  }
  const refuse = async (e: unknown, i = calls.length - 1) => { await act(async () => { calls[i].reject(e) }); await advance(0) }
  const dimmed = () => screen.getByTestId('sequence-root').getAttribute('data-dimmed')
  const sent = () => calls.map((c) => c.opts.params)
  const paramInputs = () => [...screen.getByRole('group', { name: 'Parameters' }).querySelectorAll('input')].map((i) => `${i.labels![0].textContent}=${i.value}`)

  async function open(path?: string) {
    await setup(stream, path)
    await advance(300)
    await answer()
  }

  it('has no panel without parameters', async () => {
    await setup(saved)
    await advance(300)
    await answer([])
    expect(screen.queryByRole('group', { name: 'Parameters' })).toBeNull()
  })

  it('a changed value goes with the preview after the debounce; the text, the URL and Save know nothing of it', async () => {
    await open()
    expect(paramInputs()).toEqual(['cap=5min', 'plan=pro'])
    const url = nav.router.history.location.href
    input('cap').focus()
    change('cap', '2min')
    expect(dimmed()).toBe('true')
    await advance(299)
    expect(calls).toHaveLength(1)
    await advance(1)
    expect(calls).toHaveLength(2)
    expect(calls[1]).toMatchObject({ query: SOL, opts: { params: { cap: '2min' } } })
    expect(paramInputs()).toEqual(['cap=2min', 'plan=pro'])
    await answer()
    expect(dimmed()).toBe('false')
    expect(document.activeElement).toBe(input('cap'))
    expect(text()).toBe(SOL)
    await advance(1000)
    expect(nav.router.history.location.href).toBe(url)
    expect(JSON.stringify(Object.entries(sessionStorage))).not.toContain('2min')
    expect(screen.queryByText('unsaved changes')).toBeNull()
    await act(async () => { fireEvent.click(button('Save')) })
    const body = vi.mocked(streamsApi.update).mock.calls[0][1]
    expect(body.sol).toBe(SOL)
    expect(JSON.stringify(body)).not.toContain('2min')
    expect(body).not.toHaveProperty('params')
    expect(body).not.toHaveProperty('solParams')
  })

  it('Save sends neither the parameters of the stored stream nor the tried ones', async () => {
    await setup({ ...stream, solParams: [CAP, PLAN] })
    await advance(300)
    await answer()
    change('cap', '2min')
    await act(async () => { fireEvent.click(button('Save')) })
    expect(vi.mocked(streamsApi.update).mock.calls[0][1]).toEqual({
      name: 'Orders', entityType: 'order', sol: SOL, solOutput: 'events', output: 'events' })
  })

  it.each([
    ['a valid value', '2min', false],
    ['an unreadable one, to be fixed there', '2mi', true],
  ])('the replay dialog starts from the values tried here: %s', async (_, value, blocked) => {
    const estimate = vi.spyOn(streamsApi, 'estimate').mockReturnValue(new Promise(() => {}))
    await setup({ ...stream, entityId: 'e-1', solParams: [CAP, PLAN] })
    await advance(300)
    await answer()
    change('cap', value)
    fireEvent.click(button('Replay to topic'))
    const dialog = within(screen.getByRole('dialog', { name: /Replay Orders/ }))
    expect((dialog.getByLabelText('cap') as HTMLInputElement).value).toBe(value)
    expect((dialog.getByLabelText('plan') as HTMLInputElement).value).toBe('pro')
    expect((dialog.getByRole('button', { name: 'Start' }) as HTMLButtonElement).disabled).toBe(blocked)
    await advance(300)
    expect(estimate.mock.calls.map((c) => c[1].params)).toEqual(blocked ? [] : [{ cap: '2min' }])
    // values tried in the dialog stay there
    fireEvent.change(dialog.getByLabelText('cap'), { target: { value: '9min' } })
    fireEvent.click(dialog.getByRole('button', { name: 'Close' }))
    expect(input('cap').value).toBe(value)
  })

  it('a value whose parameter the saved stream has with another type does not reach the dialog', async () => {
    vi.spyOn(streamsApi, 'estimate').mockReturnValue(new Promise(() => {}))
    await setup({ ...stream, solParams: [CAP, PLAN] })
    await advance(300)
    await answer()
    type(SOL.replace("plan = 'pro'", 'plan = 3'))
    await advance(300)
    await answer([CAP, { name: 'plan', type: 'integer', default: 3 }])
    change('plan', '7')
    type(SOL) // back at the saved query, before the next answer
    fireEvent.click(button('Replay to topic'))
    const dialog = within(screen.getByRole('dialog', { name: /Replay Orders/ }))
    expect((dialog.getByLabelText('plan') as HTMLInputElement).value).toBe('pro')
  })

  it('a wait made a parameter is one undo step', async () => {
    await setup(saved)
    await advance(300)
    await answer([])
    fireEvent.click(button('Cap… gap 1'))
    fireEvent.click(screen.getByLabelText('Use a parameter'))
    fireEvent.click(button('Apply'))
    expect(text()).toBe('param cap = 2s\nmatch created >> Gap1()* >> paid\nfilter MATCHED\nset Gap1.pace = least(Gap1.dt, $cap)')
    act(() => { undo(view()) })
    expect(text()).toBe(DEFAULT)
  })

  it('a value written differently from the default is no change', async () => {
    await open()
    change('cap', '300s')
    await advance(1000)
    expect(calls).toHaveLength(1)
    expect(button('Set as default').disabled).toBe(true)
  })

  it('the Table tab asks with the same values, once', async () => {
    await open('/streams/orders/edit?tab=table')
    expect(groupCalls).toHaveLength(1)
    await act(async () => { groupCalls[0].resolve(groupsResult()) })
    change('plan', 'free')
    expect(screen.getByTestId('group-table').getAttribute('data-dimmed')).toBe('true')
    await advance(300)
    expect(groupCalls.map((c) => c.body.params)).toEqual([undefined, { plan: 'free' }])
    expect(sent()).toEqual([undefined, { plan: 'free' }])
  })

  it('an invalid value asks nothing, also with an edited text; the last preview stays, not current', async () => {
    await open()
    change('cap', '2mi')
    await advance(1000)
    expect(calls).toHaveLength(1)
    expect(dimmed()).toBe('true')
    expect(screen.getByText('Use a duration like 2s, 5min, 1h')).toBeTruthy()
    expect(screen.getByRole('button', { name: 'entity e-1' })).toBeTruthy()
    act(() => { runScopeHandlers(view(), new KeyboardEvent('keydown', { key: 'Enter', ctrlKey: true }), 'editor') })
    type(`${SOL} `)
    await advance(1000)
    expect(calls).toHaveLength(1)
    change('cap', '2min')
    await advance(300)
    expect(calls).toHaveLength(2)
    expect(calls[1]).toMatchObject({ query: `${SOL} `, opts: { params: { cap: '2min' } } })
  })

  it('an invalid value over a default dims the table until it is valid again', async () => {
    await open('/streams/orders/edit?tab=table')
    await act(async () => { groupCalls[0].resolve(groupsResult()) })
    await advance(0)
    const tableDimmed = () => screen.getByTestId('group-table').getAttribute('data-dimmed')
    expect(tableDimmed()).toBe('false')
    change('cap', 'abc')
    expect(tableDimmed()).toBe('true')
    await advance(1000)
    expect(tableDimmed()).toBe('true')
    change('cap', '5min')
    expect(tableDimmed()).toBe('false')
    expect(groupCalls).toHaveLength(1)
  })

  it('an invalid value over a default dims the session panel until it is valid again', async () => {
    await open()
    const stale = () => screen.getByTestId('session-panel').getAttribute('data-stale')
    expect(stale()).toBeNull()
    change('cap', 'abc')
    expect(stale()).toBe('true')
    change('cap', '5min')
    expect(stale()).toBeNull()
  })

  it('Ctrl-Enter with an invalid value over a default reloads neither the preview nor the table', async () => {
    await open('/streams/orders/edit?tab=table')
    await act(async () => { groupCalls[0].resolve(groupsResult()) })
    await advance(0)
    const run = () => act(() => { runScopeHandlers(view(), new KeyboardEvent('keydown', { key: 'Enter', ctrlKey: true }), 'editor') })
    change('cap', 'abc')
    run()
    await advance(1000)
    expect([calls.length, groupCalls.length]).toEqual([1, 1])
    change('cap', '5min')
    run()
    await advance(0)
    expect([calls.length, groupCalls.length]).toEqual([2, 2])
  })

  it('back from an invalid value to the default asks nothing', async () => {
    await open()
    change('cap', '5mi')
    change('cap', '5min')
    await advance(1000)
    expect(calls).toHaveLength(1)
    expect(dimmed()).toBe('false')
  })

  it('an invalid value of a parameter removed from the text no longer blocks', async () => {
    await open()
    change('cap', 'x')
    type(`param plan = 'pro'\n${DEFAULT}`)
    await advance(300)
    expect(sent()).toEqual([undefined, undefined])
    await answer([PLAN])
    expect(paramInputs()).toEqual(['plan=pro'])
    expect(button('Reset').disabled).toBe(true)
  })

  it('Set as default rewrites only the changed literals, asks once, and one undo restores the text', async () => {
    await open()
    change('cap', '2min')
    await advance(300)
    await answer()
    fireEvent.click(button('Set as default'))
    const edited = SOL.replace('5min', '2min')
    expect(text()).toBe(edited)
    expect(paramInputs()).toEqual(['cap=2min', 'plan=pro'])
    expect(button('Set as default').disabled).toBe(true)
    expect(button('Reset').disabled).toBe(true)
    await advance(300)
    expect(calls).toHaveLength(3)
    expect(calls[2].query).toBe(edited)
    expect(calls[2].opts.params).toBeUndefined()
    await answer([{ ...CAP, default: '2min' }, PLAN])
    await advance(1000)
    expect(calls).toHaveLength(3)
    act(() => { undo(view()) })
    expect(text()).toBe(SOL)
    expect(paramInputs()).toEqual(['cap=5min', 'plan=pro'])
  })

  it('typing the value into the param line keeps it, without a second request', async () => {
    await open()
    change('cap', '2min')
    await advance(300)
    await answer()
    type(SOL.replace('5min', '2min'))
    await advance(300)
    expect(calls[2].opts.params).toBeUndefined()
    await answer([{ ...CAP, default: '2min' }, PLAN])
    await advance(1000)
    expect(calls).toHaveLength(3)
  })

  it('Reset goes back to the defaults', async () => {
    await open()
    change('cap', '2min')
    change('plan', '')
    await advance(300)
    expect(calls[1].opts.params).toEqual({ cap: '2min', plan: '' })
    fireEvent.click(button('Reset'))
    expect(paramInputs()).toEqual(['cap=5min', 'plan=pro'])
    expect(button('Reset').disabled).toBe(true)
    await advance(300)
    // the defaults' answer is still cached
    expect(calls).toHaveLength(2)
    expect(dimmed()).toBe('false')
  })

  it('a value survives an edit that keeps its parameter; an edit of both asks once', async () => {
    await open()
    change('cap', '2min')
    await advance(100)
    type(SOL.replace('paid\nfilter', 'paid >> paid\nfilter'))
    await advance(300)
    expect(sent()).toEqual([undefined, { cap: '2min' }])
    expect(calls[1].query).toContain('paid >> paid')
    await answer()
    expect(paramInputs()).toEqual(['cap=2min', 'plan=pro'])
  })

  const RENAMED = SOL.replace('param cap', 'param limit').replace('$cap', '$limit')
  const LIMIT: SolParam = { ...CAP, name: 'limit' }

  /** `cap` and `plan` changed, then `cap` renamed in the text; the preview (and groups) asked with both. */
  async function renamed(path?: string) {
    await open(path)
    change('cap', '2min')
    change('plan', 'free')
    await advance(300)
    await answer()
    type(RENAMED)
    await advance(300)
    expect(sent().at(-1)).toEqual({ cap: '2min', plan: 'free' })
  }

  it('after a rename it drops the value that no longer fits and asks once more', async () => {
    await renamed()
    const n = calls.length
    await refuse(problem([LIMIT, PLAN]))
    expect(screen.queryByTestId('sol-error')).toBeNull()
    expect(paramInputs()).toEqual(['limit=5min', 'plan=free'])
    await advance(300)
    expect(calls).toHaveLength(n + 1)
    expect(calls[n]).toMatchObject({ query: RENAMED, opts: { params: { plan: 'free' } } })
    expect(screen.queryByTestId('sol-error')).toBeNull()
    await answer([LIMIT, PLAN])
    await advance(1000)
    expect(calls).toHaveLength(n + 1)
    expect(dimmed()).toBe('false')
  })

  it('a second problem is an error, not another try', async () => {
    await renamed()
    const n = calls.length
    await refuse(problem([LIMIT, PLAN]))
    await advance(300)
    await refuse(problem([LIMIT], 'unknown parameter plan'))
    await advance(2000)
    expect(calls).toHaveLength(n + 1)
    expect(screen.getByTestId('sol-error').textContent).toBe('unknown parameter plan')
    // the next change of the user may try again
    type(`${RENAMED} `)
    await advance(300)
    await refuse(problem([LIMIT], 'unknown parameter plan'))
    await advance(300)
    expect(sent().slice(n + 1)).toEqual([{ plan: 'free' }, undefined])
  })

  it('a problem no dropped value explains is shown at once', async () => {
    await open()
    change('cap', '2min')
    await advance(300)
    await refuse(problem([CAP, PLAN], 'parameter cap expects duration'))
    await advance(1000)
    expect(calls).toHaveLength(2)
    expect(screen.getByTestId('sol-error').textContent).toBe('parameter cap expects duration')
    expect(paramInputs()).toEqual(['cap=2min', 'plan=pro'])
  })

  it.each([['the preview first', true, false], ['the table first', false, false], ['both before either is handled', true, true]])(
    'preview and table both refused, %s: each asks once more', async (_, previewFirst, together) => {
      await renamed('/streams/orders/edit?tab=table')
      const [n, g] = [calls.length, groupCalls.length]
      const refusePreview = () => calls[n - 1].reject(problem([LIMIT, PLAN]))
      const refuseTable = () => groupCalls[g - 1].reject(problem([LIMIT, PLAN]))
      const [first, second] = previewFirst ? [refusePreview, refuseTable] : [refuseTable, refusePreview]
      if (together) await act(async () => { first(); second() })
      else { await act(async () => { first() }); await advance(0); await act(async () => { second() }) }
      await advance(0)
      expect(screen.queryByTestId('groups-error')).toBeNull()
      expect(screen.queryByTestId('sol-error')).toBeNull()
      await advance(300)
      expect(sent().slice(n)).toEqual([{ plan: 'free' }])
      expect(groupCalls.slice(g).map((c) => c.body.params)).toEqual([{ plan: 'free' }])
      await act(async () => { calls[n].reject(problem([LIMIT], 'no plan')); groupCalls[g].reject(problem([LIMIT], 'no plan')) })
      await advance(2000)
      expect([calls.length, groupCalls.length]).toEqual([n + 1, g + 1])
      expect(screen.getByTestId('sol-error').textContent).toBe('no plan')
      expect(screen.getByTestId('groups-error').textContent).toBe('no plan')
    })

  it('a rename undone before the refusal arrives keeps the value', async () => {
    await renamed()
    const n = calls.length
    type(SOL)
    await refuse(problem([LIMIT, PLAN]))
    await advance(300)
    expect(paramInputs()).toEqual(['cap=2min', 'plan=free'])
    // answered before the rename
    expect(calls).toHaveLength(n)
  })

  it('a retyped parameter drops its value even when the server takes it', async () => {
    await open()
    change('cap', '2min')
    await advance(300)
    await answer()
    const retyped = SOL.replace('5min', "'x'")
    type(retyped)
    await advance(300)
    await answer([{ ...CAP, type: 'string', default: 'x' }, PLAN])
    await advance(300)
    expect(paramInputs()).toEqual(['cap=x', 'plan=pro'])
    expect(calls.at(-1)!.opts.params).toBeUndefined()
  })

  it('the panel stays, with its text and focus, while a broken query is typed', async () => {
    await open()
    change('cap', '2min')
    const el = input('cap')
    el.focus()
    type(`${SOL}\nset (`)
    await advance(300)
    await refuse(new ApiProblem(400, { errorCode: 'ERR_SOL_PARSE', detail: 'bad', position: 3 }))
    expect(input('cap')).toBe(el)
    expect(el.value).toBe('2min')
    expect(document.activeElement).toBe(el)
  })

  it('a parameter compared with a field offers its values, in the panel and in the replay dialog', async () => {
    vi.mocked(cassettesApi.solHints).mockResolvedValue({ sampledPerEvent: 200, eventsCut: false, events: [{ name: 'paid', sampled: 200, fields: [
      { name: 'plan', kind: 'text', indexed: false, present: 1, distinct: 2, values: [{ value: 'pro', count: 140 }, { value: 'free', count: 60 }] },
    ] }] })
    await setup({ ...stream, sol: "param plan = 'pro'\nmatch A(paid)\nfilter A[0].plan = $plan", solParams: [PLAN] })
    await advance(300)
    await answer([PLAN])
    fireEvent.focus(input('plan'))
    fireEvent.mouseDown(screen.getByRole('option', { name: /free/ }))
    await advance(300)
    expect(sent().at(-1)).toEqual({ plan: 'free' })
    await answer([PLAN])
    fireEvent.click(button('Replay to topic'))
    const box = within(screen.getByRole('dialog')).getByRole('combobox', { name: 'plan' }) as HTMLInputElement
    expect(box.value).toBe('free')
    fireEvent.focus(box)
    expect(within(screen.getByRole('listbox')).getAllByRole('option').map((o) => o.textContent)).toEqual(['pro140 of 200', 'free60 of 200'])
  })

  it('another stream starts with its defaults', async () => {
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const el = (st: StreamDefinition) => (
      <QueryClientProvider client={qc}>
        <ToastProvider><StreamEditor key={st.id} entityType="order" stream={st} /></ToastProvider>
      </QueryClientProvider>)
    nav.router = fakeRouter('/streams/orders/edit')
    const { rerender } = render(el(stream))
    await advance(300)
    await answer()
    change('cap', '2min')
    await advance(300)
    await answer()
    nav.router = fakeRouter('/streams/other/edit')
    rerender(el({ ...stream, id: 'other', sol: `${SOL}\n` }))
    await advance(300)
    await answer()
    expect(paramInputs()).toEqual(['cap=5min', 'plan=pro'])
    expect(calls.at(-1)!.opts.params).toBeUndefined()
  })
})

describe('StreamEditor field hints', () => {
  const event = (name: string) => ({ name, sampled: 200, fields: [
    { name: 'plan', kind: 'text' as const, indexed: false, present: 1, distinct: 1, values: [{ value: 'pro', count: 200 }] },
  ] })
  const hints = (...names: string[]): SolHints => ({ sampledPerEvent: 200, events: names.map(event), eventsCut: false })
  const BY_TOPIC = hints('orders.events', 'payments.events', 'other')
  const NAMED = "match 'orders.events' >> * >> 'payments.events'\nfilter MATCHED"
  const PLACEHOLDER = 'match event_a >> * >> event_b\nfilter MATCHED'
  /** Hints that answer when told to. */
  function pendingHints() {
    let answer!: { resolve(h: SolHints): void; reject(e: unknown): void }
    const spy = vi.mocked(cassettesApi.solHints).mockImplementation(() => new Promise((resolve, reject) => { answer = { resolve, reject } }))
    return { spy, resolve: (h: SolHints) => act(async () => answer.resolve(h)), reject: (e: unknown) => act(async () => answer.reject(e)) }
  }

  it('asks once per type and window, and keeps the answer for 10 minutes', async () => {
    const spy = vi.mocked(cassettesApi.solHints)
    const qc = new QueryClient({ defaultOptions: { queries: { retry: 1 } } })
    const withFrom = (from: string) => ({ ...saved, source: { from, to: '2026-12-08T00:00:00Z' } }) as StreamDefinition
    const open = async (from: string) => { await setup(withFrom(from), undefined, qc) }
    await open('2026-12-01T00:00:00Z')
    expect(spy.mock.calls.map(c => c.slice(0, 2))).toEqual([['order', { from: '2026-12-01T00:00:00Z', to: '2026-12-08T00:00:00Z' }]])
    cleanup()
    await advance(9 * 60_000)
    await open('2026-12-01T00:00:00Z')
    expect(spy).toHaveBeenCalledTimes(1)
    cleanup()
    await open('2026-12-02T00:00:00Z')
    expect(spy).toHaveBeenCalledTimes(2)
    cleanup()
    await advance(10 * 60_000 + 1)
    await open('2026-12-01T00:00:00Z')
    expect(spy).toHaveBeenCalledTimes(3)
  })

  it('says from when on messages were looked at, only when older ones were not', async () => {
    const h = pendingHints()
    await setup(saved)
    expect(screen.queryByTestId('hints-since')).toBeNull()
    await h.resolve({ ...BY_TOPIC, recordedFrom: '2026-12-12T12:32:56.916912Z' })
    expect(screen.getByTestId('hints-since').textContent)
      .toBe('Suggestions come from messages recorded since 2026-12-12 12:32:56 UTC')
    cleanup()
    const all = pendingHints()
    await setup(saved)
    await all.resolve(BY_TOPIC)
    expect(screen.queryByTestId('hints-since')).toBeNull()
  })

  it('a slow answer does not hold up the preview, and its arrival keeps the text and the undo history', async () => {
    const h = pendingHints()
    await setup(saved)
    await advance(300)
    expect(calls).toHaveLength(1)
    const editor = view()
    type('match created >> paid')
    await h.resolve(BY_TOPIC)
    expect(view()).toBe(editor)
    expect(text()).toBe('match created >> paid')
    act(() => { undo(view()) })
    expect(text()).toBe(DEFAULT)
    await advance(300)
    expect(calls).toHaveLength(1)
  })

  it('a failure is asked once and shows nothing', async () => {
    const spy = vi.mocked(cassettesApi.solHints).mockRejectedValue(new ApiProblem(503, { detail: 'slow' }))
    await setup(saved, undefined, new QueryClient({ defaultOptions: { queries: { retry: 1 } } }))
    await advance(5000)
    expect(spy).toHaveBeenCalledTimes(1)
    expect(screen.queryByRole('alert')).toBeNull()
    expect(screen.queryByText(/slow/)).toBeNull()
    expect(text()).toBe(DEFAULT)
    expect(calls).toHaveLength(1)
  })

  it('a failure is kept for 10 minutes too', async () => {
    const spy = vi.mocked(cassettesApi.solHints).mockRejectedValue(new ApiProblem(503, { detail: 'slow' }))
    const qc = new QueryClient({ defaultOptions: { queries: { retry: 1 } } })
    await setup(saved, undefined, qc)
    cleanup()
    await advance(9 * 60_000)
    await setup(saved, undefined, qc)
    expect(spy).toHaveBeenCalledTimes(1)
    // open past the 10 minutes: asked again when opened the next time
    await advance(2 * 60_000)
    cleanup()
    vi.mocked(cassettesApi.solHints).mockResolvedValue(BY_TOPIC)
    await setup(saved, undefined, qc)
    expect(spy).toHaveBeenCalledTimes(2)
  })

  it('a failed refresh keeps the hints there were', async () => {
    const spy = vi.mocked(cassettesApi.solHints).mockResolvedValue(BY_TOPIC)
    vi.mocked(cassettesApi.getEntityMessageTypes).mockResolvedValue([])
    const qc = new QueryClient()
    await setup(saved, undefined, qc)
    await advance(10 * 60_000 + 1)
    cleanup()
    spy.mockRejectedValue(new ApiProblem(503, { detail: 'slow' }))
    await setup(saved, undefined, qc)
    expect(spy).toHaveBeenCalledTimes(2)
    cleanup()
    await setup(null, undefined, qc)
    expect(text()).toBe(NAMED)
    expect(spy).toHaveBeenCalledTimes(2)
  })

  it('a request aborted by closing the editor or by another window is asked again', async () => {
    const spy = vi.mocked(cassettesApi.solHints).mockImplementation((_type, _window, signal) =>
      new Promise((_, reject) => signal!.addEventListener('abort', () => reject(signal!.reason))))
    const qc = new QueryClient()
    await setup(saved, undefined, qc)
    cleanup()
    await advance(0)
    expect(spy.mock.calls[0][2]!.aborted).toBe(true)
    const el = (from?: string) => (
      <QueryClientProvider client={qc}><ToastProvider>
        <StreamEditor entityType="order" stream={{ ...saved, ...(from && { source: { from } }) } as StreamDefinition} />
      </ToastProvider></QueryClientProvider>)
    const { rerender } = render(el())
    await advance(0)
    expect(spy).toHaveBeenCalledTimes(2)
    rerender(el('2026-12-02T00:00:00Z'))
    await advance(0)
    expect(spy.mock.calls[1][2]!.aborted).toBe(true)
    rerender(el())
    await advance(0)
    expect(spy.mock.calls.map((c) => c[1].from)).toEqual([undefined, undefined, '2026-12-02T00:00:00Z', undefined])
  })

  describe('of a type whose events are named by topic', () => {
    beforeEach(() => { vi.mocked(cassettesApi.getEntityMessageTypes).mockResolvedValue([]) })

    it('a new stream opens at once with the placeholders, which become real names', async () => {
      const h = pendingHints()
      await setup(null, '/streams/new?entityType=order&example=e-1')
      expect(text()).toBe(PLACEHOLDER)
      const editor = view()
      screen.getByRole('textbox', { name: 'Name' }).focus()
      await advance(2000)
      await h.resolve(BY_TOPIC)
      expect(view()).toBe(editor)
      expect(text()).toBe(NAMED)
      expect(document.activeElement).toBe(screen.getByRole('textbox', { name: 'Name' }))
      await advance(300)
      // the placeholders match nothing: they were never asked for
      expect(calls.map(c => c.query)).toEqual([NAMED])
      await act(async () => { calls[0].resolve(result()) })
      // not an edit: nothing to link to, and the linked example stays
      expect(search().get('sol')).toBeNull()
      expect(search().get('example')).toBe('e-1')
    })

    it('real names are no undo step, and leave the cursor where it was', async () => {
      const h = pendingHints()
      await setup()
      act(() => { view().dispatch({ selection: { anchor: PLACEHOLDER.length } }) })
      await h.resolve(BY_TOPIC)
      expect(view().state.selection.main.head).toBe(NAMED.length)
      act(() => { undo(view()) })
      expect(text()).toBe(NAMED)
      act(() => { view().dispatch({ changes: { from: NAMED.length, insert: ' // x' } }) })
      act(() => { undo(view()) })
      expect(text()).toBe(NAMED)
    })

    it('names in the cache are there at once', async () => {
      const h = pendingHints()
      const qc = new QueryClient()
      qc.setQueryData(['entity-message-types', 'order'], [])
      render(<QueryClientProvider client={qc}><ToastProvider><StreamEditor entityType="order" stream={null} /></ToastProvider></QueryClientProvider>)
      expect(text()).toBe(PLACEHOLDER)
      await advance(0)
      await h.resolve(BY_TOPIC)
      expect(text()).toBe(NAMED)
    })

    it('start it at once from the cache', async () => {
      const qc = new QueryClient()
      await setup(null, undefined, qc)
      cleanup()
      vi.mocked(cassettesApi.solHints).mockResolvedValue(BY_TOPIC)
      qc.setQueryData(['sol-hints', 'order', null, null], BY_TOPIC)
      render(<QueryClientProvider client={qc}><ToastProvider><StreamEditor entityType="order" stream={null} /></ToastProvider></QueryClientProvider>)
      expect(text()).toBe(NAMED)
    })

    it.each([['fail', undefined], ['have one event', hints('orders.events')], ['have none', hints()]])('leave the placeholders when they %s', async (_, answer) => {
      const h = pendingHints()
      await setup()
      await (answer ? h.resolve(answer) : h.reject(new Error('503')))
      expect(text()).toBe(PLACEHOLDER)
    })

    it('the placeholders are previewed when no names come', async () => {
      const h = pendingHints()
      await setup()
      await advance(9000)
      expect(calls).toHaveLength(0)
      expect(screen.getByText('Loading preview…')).toBeTruthy()
      await h.reject(new Error('503'))
      await advance(0)
      expect(calls.map(c => c.query)).toEqual([PLACEHOLDER])
    })

    it.each<[string, () => void, string]>([
      ['typed', () => type('match mine'), 'match mine'],
      ['typed and undone', () => { type('match mine'); act(() => { undo(view()) }) }, PLACEHOLDER],
      ['run', () => act(() => { runScopeHandlers(view(), new KeyboardEvent('keydown', { key: 'Enter', ctrlKey: true }), 'editor') }), PLACEHOLDER],
    ])('a text that was %s is not replaced, and its preview does not wait', async (_, edit, expected) => {
      const h = pendingHints()
      await setup()
      await advance(300)
      edit()
      await advance(300)
      expect(calls.map(c => c.query)).toEqual([expected])
      await h.resolve(BY_TOPIC)
      await advance(1000)
      expect(text()).toBe(expected)
      expect(calls).toHaveLength(1)
    })

    it('a text being saved is not replaced', async () => {
      const h = pendingHints()
      await setup()
      fireEvent.change(screen.getByRole('textbox', { name: 'Name' }), { target: { value: 'S' } })
      fireEvent.change(screen.getByRole('textbox', { name: 'Id' }), { target: { value: 's' } })
      vi.mocked(streamsApi.create).mockImplementation(() => new Promise(() => {}))
      await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Save' })) })
      await h.resolve(BY_TOPIC)
      expect(text()).toBe(PLACEHOLDER)
      expect(vi.mocked(streamsApi.create).mock.calls[0][0]).toMatchObject({ sol: PLACEHOLDER })
    })

    it('"Include unmatched" shows sequences while the names are on their way', async () => {
      pendingHints()
      await setup(null, '/streams/new?entityType=order&unmatched=true')
      await advance(300)
      expect(calls.map(c => c.query)).toEqual([PLACEHOLDER])
    })

    it('the Table tab does not ask for the placeholders either', async () => {
      const groups = vi.spyOn(cassettesApi, 'solGroups').mockImplementation(() => new Promise(() => {}))
      const h = pendingHints()
      await setup(null, '/streams/new?entityType=order&tab=table')
      await advance(1000)
      await h.resolve(BY_TOPIC)
      await advance(1000)
      expect(groups.mock.calls.map((c) => c[1].query)).toEqual([NAMED])
    })

    it('a linked query that equals the placeholders is not replaced', async () => {
      const h = pendingHints()
      await setup(null, `/streams/new?entityType=order&sol=${encodeURIComponent(PLACEHOLDER)}`)
      await h.resolve(BY_TOPIC)
      expect(text()).toBe(PLACEHOLDER)
    })

    it('replace neither a linked query nor a saved one', async () => {
      const h = pendingHints()
      await setup(null, '/streams/new?entityType=order&sol=match%20linked')
      expect(text()).toBe('match linked')
      await h.resolve(BY_TOPIC)
      expect(text()).toBe('match linked')
      cleanup()
      await setup({ ...saved, sol: '' })
      expect(text()).toBe('')
      await h.resolve(BY_TOPIC)
      expect(text()).toBe('')
    })
  })

  it('do not name a new stream when there are message types, nor hold it up', async () => {
    pendingHints()
    await setup()
    expect(text()).toBe(DEFAULT)
  })
})

describe('StreamEditor recipes', () => {
  const chip = () => screen.getByRole('button', { name: /^x, step 2 of 3/ })
  const open = async () => {
    fireEvent.contextMenu(chip())
    await advance(0)
  }
  async function start() {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
  }

  it('adds a recipe without blanks on a pick, as one undo step', async () => {
    await start()
    await open()
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Remove repeats of x/ })) })
    expect(text()).toBe(`${DEFAULT}\ncollapse x`)
    act(() => { undo(view()) })
    expect(text()).toBe(DEFAULT)
  })

  it('loads the recipes once, not for each menu', async () => {
    await start()
    for (let i = 0; i < 2; i++) {
      await open()
      expect(screen.getByRole('menuitem', { name: /Remove repeats of x/ })).toBeTruthy()
      fireEvent.keyDown(screen.getByRole('menu'), { key: 'Escape' })
      await advance(0)
    }
    expect(solRecipesApi.list).toHaveBeenCalledTimes(1)
  })

  it('keeps the other items working when the recipes fail to load', async () => {
    vi.mocked(solRecipesApi.list).mockRejectedValue(new Error('down'))
    await start()
    await open()
    expect(screen.getByRole('menuitem', { name: /Recipes couldn't be loaded/ }).getAttribute('aria-disabled')).toBe('true')
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Only sessions with x/ })) })
    expect(text()).toBe(`${DEFAULT}\nfilter 'x' in SEQ.name`)
  })

  it.each([
    ['one with blanks', /Keep only entities where/],
    ['Manage recipes', /Manage recipes/],
  ])('leaves the query alone on a pick of %s', async (_, name) => {
    vi.mocked(solRecipesApi.list).mockResolvedValue([...builtInRecipes(), savedRecipe('m', 'Mine', 'filter MATCHED', ['tag'])])
    await start()
    fireEvent.contextMenu(screen.getByRole('button', { name: /^created, step 1 of 3/ }))
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name })) })
    await advance(0)
    expect(screen.queryByRole('menu')).toBeNull()
    expect(text()).toBe(DEFAULT)
  })
})

describe('StreamEditor recipe form', () => {
  const PICKED = `${DEFAULT.replace('>> paid', '>> Paid(paid)')}\nfilter Paid[0].plan = 'pro'`
  const form = () => screen.queryByRole('group', { name: 'Keep only entities where' })
  const field = () => screen.getByLabelText('field') as HTMLInputElement
  const addButton = () => screen.getByRole('button', { name: 'Add' }) as HTMLButtonElement
  const fill = () => {
    fireEvent.change(field(), { target: { value: 'plan' } })
    fireEvent.change(screen.getByLabelText('value'), { target: { value: 'pro' } })
  }
  async function pick() {
    fireEvent.contextMenu(screen.getByRole('button', { name: /^paid, step 3 of 3/ }))
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Keep only entities where/ })) })
    await advance(0)
    expect(form()).toBeTruthy()
  }
  async function start(stream: StreamDefinition | null = null) {
    await setup(stream)
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
  }
  beforeEach(() => {
    vi.spyOn(cassettesApi, 'solGroups').mockResolvedValue(groupsResult({ remaining: 53, scanned: 100, hasMore: true }))
  })

  it('opens with the first control focused, counts with the saved window, and adds as one undo step', async () => {
    await start({ ...saved, source: { from: '2026-12-01T00:00:00Z', messageTypes: ['paid'] } } as StreamDefinition)
    await pick()
    expect(document.activeElement).toBe(field())
    expect(text()).toBe(DEFAULT)
    fill()
    await advance(300)
    expect(vi.mocked(cassettesApi.solGroups).mock.calls[0][1]).toMatchObject({
      query: PICKED, maxSequences: 100, speed: 1, from: '2026-12-01T00:00:00Z', messageTypes: ['paid'],
    })
    expect(screen.getByTestId('recipe-effect').textContent).toBe('53 of the first 100 entities stay')
    fireEvent.click(addButton())
    await advance(0)
    expect(form()).toBeNull()
    expect(text()).toBe(PICKED)
    act(() => { undo(view()) })
    expect(text()).toBe(DEFAULT)
  })

  it('Cancel leaves the query and returns focus to the step', async () => {
    await start()
    const chip = () => screen.getByRole('button', { name: /^paid, step 3 of 3/ })
    chip().focus()
    await pick()
    fireEvent.keyDown(field(), { key: 'Escape' })
    await advance(0)
    expect(form()).toBeNull()
    expect(text()).toBe(DEFAULT)
    expect(document.activeElement).toBe(chip())
  })

  it('replaces an open Timing form, and Timing replaces it', async () => {
    await start()
    const timing = () => screen.queryByRole('group', { name: /^Timing / })
    fireEvent.click(screen.getByRole('button', { name: 'Cap… gap 1' }))
    await pick()
    expect(timing()).toBeNull()
    expect(form()).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Cap… gap 1' }))
    expect(form()).toBeNull()
    expect(timing()).toBeTruthy()
  })

  it('a Timing form opens right under its step, and its button closes it', async () => {
    await start()
    const cap = screen.getByRole('button', { name: 'Cap… gap 1' })
    fireEvent.click(cap)
    const timing = screen.getByRole('group', { name: /^Timing / })
    expect(cap.closest('li')!.nextElementSibling!.contains(timing)).toBe(true)
    expect(cap.getAttribute('aria-expanded')).toBe('true')
    expect(screen.getByRole('button', { name: 'Scale… gap 1' }).getAttribute('aria-expanded')).toBe('false')
    fireEvent.click(cap)
    expect(screen.queryByRole('group', { name: /^Timing / })).toBeNull()
  })

  it('outlives a look at another tab, and a form opened there brings the model back', async () => {
    await start()
    await pick()
    fill()
    fireEvent.click(screen.getByRole('tab', { name: 'Fields' }))
    fireEvent.click(screen.getByRole('tab', { name: 'Model' }))
    expect(within(form()!).getByTestId('recipe-line')).toBeTruthy()
    fireEvent.click(within(form()!).getByRole('button', { name: 'Cancel' }))
    fireEvent.click(screen.getByRole('tab', { name: 'Fields' }))
    await pick()
    expect(screen.getByRole('tab', { name: 'Model' }).getAttribute('aria-selected')).toBe('true')
    expect(form()).toBeTruthy()
  })

  it('still targets its step after text above it is edited, keeping what was typed', async () => {
    await start()
    await pick()
    fill()
    const shifted = `// a note\n${DEFAULT}`
    type(shifted)
    await advance(0)
    expect(addButton().disabled).toBe(true)
    await advance(300)
    await act(async () => { calls[1].resolve(resultFor(shifted)) })
    expect(field().value).toBe('plan')
    fireEvent.click(addButton())
    expect(text()).toBe(`// a note\n${PICKED}`)
  })

  it('closes when its step is removed from the pattern', async () => {
    await start()
    await pick()
    const without = 'match created >> *\nfilter MATCHED'
    type(without)
    await advance(300)
    const r = resultFor(without)
    r.model = r.model.filter((m) => m.label !== 'paid')
    await act(async () => { calls[1].resolve(r) })
    await advance(0)
    expect(form()).toBeNull()
    expect(text()).toBe(without)
  })

  it('closes when another step takes its element number', async () => {
    await start()
    await pick()
    const renamed = 'match created >> * >> sent\nfilter MATCHED'
    type(renamed)
    await advance(300)
    const r = resultFor(renamed)
    r.model = r.model.map((m) => m.label === 'paid'
      ? { ...m, label: 'sent', sourceStart: renamed.indexOf('sent'), sourceEnd: renamed.indexOf('sent') + 4 } : m)
    await act(async () => { calls[1].resolve(r) })
    await advance(0)
    expect(form()).toBeNull()
  })

  it.each([
    ['a later combine', `${DEFAULT}\ncombine n = 1`, 'A later combine removes this step'],
    ['a later match', `${DEFAULT}\nmatch Z(z)`, 'A later match removes this step'],
    ['match split', DEFAULT.replace('match ', 'match split '), 'match split leaves no steps to use'],
  ])('turns Add off once a preview shows %s', async (_, edited, reason) => {
    await start()
    await pick()
    fill()
    type(edited)
    await advance(300)
    await act(async () => { calls[1].resolve(resultFor(edited)) })
    await advance(300)
    expect(addButton().disabled).toBe(true)
    expect(screen.getByTestId('recipe-problem').textContent).toBe(reason)
    expect(cassettesApi.solGroups).not.toHaveBeenCalled()
  })

  it('follows its step when another is inserted before it', async () => {
    await start()
    await pick()
    fill()
    const longer = DEFAULT.replace('match ', 'match x >> ')
    type(longer)
    await advance(300)
    const r = resultFor(longer)
    r.model = [r.model[0], { ...r.model[1], label: 'x', sourceStart: 6, sourceEnd: 7 },
      ...r.model.slice(1).map((m) => m.element === null ? m : { ...m, element: m.element + 1 })]
    r.model[1] = { ...r.model[1], element: 0 }
    await act(async () => { calls[1].resolve(r) })
    await advance(0)
    expect(form()).toBeTruthy()
    fireEvent.click(addButton())
    expect(text()).toBe(`${longer.replace('>> paid', '>> Paid(paid)')}\nfilter Paid[0].plan = 'pro'`)
  })

  it.each([
    ['moves', `// a note\n${DEFAULT}`],
    ['goes', 'match created >> *\nfilter MATCHED'],
  ])('keeps a form without tag blanks, picked on an old preview, when the step %s', async (_, edited) => {
    vi.mocked(solRecipesApi.list).mockResolvedValue(
      [savedRecipe('m', 'Mine', 'filter {{name:string}} in SEQ.name', ['tag'])])
    await start()
    // picked before the preview of the edited text is there: the click's offsets are the old query's
    type(edited)
    await advance(0)
    fireEvent.contextMenu(screen.getByRole('button', { name: /^paid, step 3 of 3/ }))
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: /Mine/ })) })
    await advance(300)
    const r = resultFor(edited)
    if (!edited.includes('paid')) r.model = r.model.filter((m) => m.label !== 'paid')
    await act(async () => { calls[1].resolve(r) })
    await advance(0)
    const mine = screen.getByRole('group', { name: 'Mine' })
    fireEvent.change(within(mine).getByLabelText('name'), { target: { value: 'paid' } })
    fireEvent.click(within(mine).getByRole('button', { name: 'Add' }))
    expect(text()).toBe(`${edited}\nfilter 'paid' in SEQ.name`)
  })
})

describe('StreamEditor saving and managing recipes', () => {
  const ADDED = `${DEFAULT}\nfilter 'x' in SEQ.name`
  const saveButton = () => screen.queryByRole('button', { name: 'Save as recipe…' })
  const chip = () => screen.getByRole('button', { name: /^x, step 2 of 3/ })
  const paid = () => screen.getByRole('button', { name: /^paid, step 3 of 3/ })
  const dialog = (name: string) => screen.queryByRole('dialog', { name })
  async function start() {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result()) })
  }
  async function pick(on: () => HTMLElement, item: RegExp) {
    fireEvent.contextMenu(on())
    await advance(0)
    await act(async () => { fireEvent.click(screen.getByRole('menuitem', { name: item })) })
    await advance(0)
  }
  const press = async (el: HTMLElement) => {
    await act(async () => { fireEvent.click(el) })
    await advance(0)
  }
  /** The server's list, with what gets saved. */
  function serverRecipes(...saved: SolRecipe[]) {
    let stored = [...builtInRecipes(), ...saved]
    vi.mocked(solRecipesApi.list).mockImplementation(async () => stored)
    return vi.spyOn(solRecipesApi, 'create').mockImplementation(async (body) => {
      const made = savedRecipe(body.id, body.name, body.template, body.appliesTo)
      stored = [...stored, made]
      return made
    })
  }

  it.each([
    ['a menu edit', () => pick(chip, /Only sessions with x/)],
    ['a recipe without blanks', () => pick(chip, /Remove repeats of x/)],
    ['a Timing edit', async () => {
      await press(screen.getByRole('button', { name: 'Cap… gap 1' }))
      await press(screen.getByRole('button', { name: 'Apply' }))
    }],
    ['a recipe form', async () => {
      await pick(paid, /Keep only entities where/)
      fireEvent.change(screen.getByLabelText('field'), { target: { value: 'plan' } })
      fireEvent.change(screen.getByLabelText('value'), { target: { value: 'pro' } })
      await press(screen.getByRole('button', { name: 'Add' }))
    }],
  ])('offers to save %s until the text changes, undo included', async (_, edit) => {
    vi.spyOn(cassettesApi, 'solGroups').mockResolvedValue(groupsResult())
    await start()
    expect(saveButton()).toBeNull()
    await edit()
    const edited = text()
    expect(edited).not.toBe(DEFAULT)
    expect(saveButton()).toBeTruthy()
    act(() => { undo(view()) })
    expect(text()).toBe(DEFAULT)
    expect(saveButton()).toBeNull()
    type(edited)
    expect(saveButton()).toBeNull()
  })

  it('saves the edit; the recipe is in the next menu and focus is back on the button', async () => {
    const create = serverRecipes()
    await start()
    await pick(chip, /Only sessions with x/)
    expect(text()).toBe(ADDED)
    saveButton()!.focus()
    await press(saveButton()!)
    const inDialog = within(dialog('Save as recipe')!)
    fireEvent.change(inDialog.getByLabelText('Name'), { target: { value: 'With this one' } })
    await press(inDialog.getByRole('button', { name: 'Save' }))
    expect(create).toHaveBeenCalledWith({
      id: 'with-this-one', name: 'With this one', template: 'filter {{event:event}} in SEQ.name', appliesTo: ['chip'],
    })
    expect(dialog('Save as recipe')).toBeNull()
    expect(document.activeElement).toBe(saveButton())
    fireEvent.contextMenu(chip())
    await advance(0)
    expect(screen.getByRole('menuitem', { name: /With this one/ })).toBeTruthy()
  })

  it.each(['Cancel', 'Escape'])('returns focus to the button when the dialog is left with %s', async (leave) => {
    await start()
    await pick(chip, /Only sessions with x/)
    saveButton()!.focus()
    await press(saveButton()!)
    expect(document.activeElement).toBe(within(dialog('Save as recipe')!).getByLabelText('Name'))
    if (leave === 'Cancel') await press(screen.getByRole('button', { name: 'Cancel' }))
    else await act(async () => { fireEvent.keyDown(document.activeElement!, { key: 'Escape' }) })
    await advance(0)
    expect(dialog('Save as recipe')).toBeNull()
    expect(document.activeElement).toBe(saveButton())
  })

  it('manages the saved recipes and returns focus to the step', async () => {
    serverRecipes(savedRecipe('m', 'Mine', 'filter MATCHED', ['tag']))
    await start()
    paid().focus()
    await pick(paid, /Manage recipes/)
    expect(dialog('Manage recipes')).toBeTruthy()
    await press(screen.getByRole('button', { name: 'Close' }))
    expect(dialog('Manage recipes')).toBeNull()
    expect(document.activeElement).toBe(paid())
  })

  it('returns focus to the editor when the step is gone by the time the dialog closes', async () => {
    serverRecipes(savedRecipe('m', 'Mine', 'filter MATCHED', ['tag']))
    await start()
    type(`// a note\n${DEFAULT}`)
    await pick(paid, /Manage recipes/)
    await advance(300)
    await act(async () => { calls[1].resolve(result([])) })
    await press(screen.getByRole('button', { name: 'Close' }))
    expect(document.activeElement).toBe(view().contentDOM)
  })
})

describe('StreamEditor pins, order, history, runs and timeline edits', () => {
  const item = (name: string | RegExp) => within(screen.getByRole('list', { name: 'Sequence elements' })).getByRole('button', { name })
  const rowNames = () => within(screen.getByRole('list', { name: 'Sequence elements' })).getAllByRole('button')
    .map((b) => b.getAttribute('aria-label')!).filter((l) => l.startsWith('entity '))
  const pick = (name: string | RegExp) => act(async () => { fireEvent.click(screen.getByRole('menuitem', { name })) })
  const answer = (i: number, r: SolBatchResult) => act(async () => { calls[i].resolve(r) })

  it('a pinned entity goes on top, stays there for another query, and is asked for when no page has it', async () => {
    await setup(saved)
    await advance(300)
    await answer(0, result(['e-1', 'e-2']))
    fireEvent.contextMenu(item('entity e-2'))
    await pick('Pin on top')
    expect(rowNames()).toEqual(['entity e-2, pinned', 'entity e-1'])
    expect(search().getAll('pin')).toEqual(['e-2'])
    expect(cassettesApi.solExamples).not.toHaveBeenCalled()

    let settle!: (r: SolBatchResult) => void
    vi.mocked(cassettesApi.solExamples).mockImplementation(() => new Promise((resolve) => { settle = resolve }))
    type('match created >> * >> paid')
    await advance(300)
    await answer(1, result(['e-1']))
    // not a mix of two queries: the earlier rows stay until the pinned one is there
    expect(rowNames()).toEqual(['entity e-2, pinned', 'entity e-1'])
    expect(cassettesApi.solExamples).toHaveBeenCalledWith('order', 'match created >> * >> paid', expect.objectContaining({ entityIds: ['e-2'] }))
    await act(async () => { settle(result(['e-2'])) })
    await advance(0)
    expect(rowNames()).toEqual(['entity e-2, pinned', 'entity e-1'])
    fireEvent.contextMenu(item('entity e-2, pinned'))
    await pick('Unpin')
    expect(rowNames()).toEqual(['entity e-1'])
  })

  it('shows the loaded rows when the pinned entity cannot be loaded', async () => {
    vi.mocked(cassettesApi.solExamples).mockRejectedValue(new Error('busy'))
    await setup(saved, '/streams/orders/edit?pin=gone')
    await advance(300)
    await answer(0, result(['e-1']))
    await advance(0)
    expect(rowNames()).toEqual(['entity e-1'])
  })

  it('Shuffle asks for another order, from the first page, and In order goes back', async () => {
    await setup(saved)
    await advance(300)
    expect(calls[0].opts.sample).toBeUndefined()
    await answer(0, result(['e-1']))
    fireEvent.click(screen.getByRole('button', { name: 'Shuffle' }))
    await advance(0)
    expect(calls[1].opts.sample).toBe(Number(search().get('sample')))
    expect(calls[1].opts.sample).toBeGreaterThan(0)
    expect(calls[1].opts.cursor ?? null).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'In order' }))
    expect(search().has('sample')).toBe(false)
  })

  it('keeps a query that worked in the history, and restores one as a change that can be undone', async () => {
    await setup(saved)
    type('match created')
    await advance(300)
    await answer(1, result())
    await advance(3000)
    type('match paid')
    fireEvent.click(screen.getByRole('tab', { name: 'History' }))
    fireEvent.click(within(screen.getByRole('list', { name: 'Earlier queries' })).getByRole('button', { name: 'match created' }))
    expect(text()).toBe('match created')
    act(() => { undo(view()) })
    expect(text()).toBe('match paid')
    fireEvent.click(screen.getByRole('button', { name: 'Clear history' }))
    expect(screen.queryByRole('list', { name: 'Earlier queries' })).toBeNull()
  })

  it('inserts an event and a field of the hints at the cursor', async () => {
    vi.mocked(cassettesApi.solHints).mockResolvedValue({
      sampledPerEvent: 200, eventsCut: false,
      events: [{ name: 'created', sampled: 3, fields: [{ name: 'amount', kind: 'number', indexed: false, present: 1, distinct: 2, values: [{ value: 5, count: 2 }] }] }],
    })
    await setup(saved)
    type('match created\nfilter ')
    act(() => { view().dispatch({ selection: { anchor: view().state.doc.length } }) })
    fireEvent.click(screen.getByRole('tab', { name: 'Fields' }))
    fireEvent.click(screen.getByRole('button', { name: /^amount/ }))
    expect(text()).toBe('match created\nfilter created[0].amount')
    fireEvent.click(screen.getByRole('tab', { name: 'Events' }))
    fireEvent.click(within(screen.getByRole('list', { name: 'Events' })).getByRole('button', { name: 'created' }))
    expect(text()).toBe('match created\nfilter created[0].amountcreated')
  })

  it('a run of events chosen with Shift narrows the sessions to those with it', async () => {
    await setup(saved)
    await advance(300)
    const r = result()
    r.examples[0].recorded = recordedOf(['created', 'x', 'paid'])
    r.examples[0].sources = [0, 1, 2]
    await answer(0, r)
    const first = item(/^created, step/)
    first.focus()
    fireEvent.keyDown(first, { key: 'ArrowRight', shiftKey: true })
    expect(screen.getByTestId('event-run').textContent).toContain('2 events selected')
    fireEvent.click(screen.getByRole('button', { name: 'Use these events…' }))
    await pick(/^Drop sessions with this run/)
    expect(text()).toBe(`match created >> x\nfilter not MATCHED\n${DEFAULT}`)
  })

  it('timeline edits write lines, list them and take them back', async () => {
    await setup(saved)
    await advance(300)
    await answer(0, result())
    fireEvent.click(screen.getByRole('checkbox', { name: 'Select ⋯' }))
    fireEvent.click(screen.getByRole('button', { name: 'Cut the time' }))
    expect(text()).toBe('match created >> Gap1()* >> paid\nfilter MATCHED\nset Gap1.pace = 0s')
    fireEvent.click(screen.getByRole('button', { name: 'Undo the last change' }))
    expect(text()).toBe(DEFAULT)
    fireEvent.click(screen.getByRole('button', { name: 'Cut the time' }))
    fireEvent.click(screen.getByRole('button', { name: 'Remove set Gap1.pace = 0s' }))
    expect(text()).toBe('match created >> Gap1()* >> paid\nfilter MATCHED')
  })

  it('a timeline edit and its undo keep the session they were made on, a typed query does not', async () => {
    await setup(saved)
    await advance(300)
    await answer(0, result(['e-1', 'e-2']))
    fireEvent.change(screen.getByRole('combobox', { name: 'Session' }), { target: { value: '1' } })
    fireEvent.click(screen.getByRole('checkbox', { name: 'Select ⋯' }))
    fireEvent.click(screen.getByRole('button', { name: 'Cut the time' }))
    await advance(300)
    expect(search().get('example')).toBe('e-2')
    fireEvent.click(screen.getByRole('button', { name: 'Undo the last change' }))
    await advance(300)
    expect(text()).toBe(DEFAULT)
    expect(search().get('example')).toBe('e-2')
    type('match created')
    await advance(300)
    expect(search().has('example')).toBe(false)
  })

  it('copies a step after another once sending it again is confirmed, and refuses next to a step that can be empty', async () => {
    await setup(saved)
    await advance(300)
    await answer(0, result())
    const tick = (name: string) => fireEvent.click(screen.getByRole('checkbox', { name: `Select ${name}` }))
    tick('created')
    fireEvent.click(screen.getByRole('button', { name: 'Copy' }))
    tick('created')
    tick('⋯')
    expect(screen.getByRole('button', { name: 'Paste after…' }).getAttribute('aria-disabled')).toBe('true')
    tick('⋯')
    tick('paid')
    fireEvent.click(screen.getByRole('button', { name: 'Paste after…' }))
    expect(text()).toBe(DEFAULT)
    fireEvent.click(screen.getByRole('button', { name: 'Send again' }))
    expect(text()).toBe('match Created(created) >> * >> Paid(paid)\nfilter MATCHED\nreplace Paid with Paid >> Created')
  })
})
