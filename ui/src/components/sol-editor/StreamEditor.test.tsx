// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { EditorView } from '@codemirror/view'
import { cassettesApi, streamsApi, type SolBatchResult, type SolModelRow, type StreamDefinition } from '../../api/client'
import { ApiProblem } from '../../api/problem'
import { ToastProvider } from '../Toast'
import { StreamEditor, defaultStreamSol } from './StreamEditor'

const navigate = vi.fn()
vi.mock('@tanstack/react-router', () => ({ useNavigate: () => navigate }))

// jsdom lacks the layout APIs CodeMirror measures with
Range.prototype.getClientRects = () => ({ length: 0, item: () => null, [Symbol.iterator]: function* () {} }) as unknown as DOMRectList
Range.prototype.getBoundingClientRect = () => new DOMRect(0, 0, 0, 0)

const DEFAULT = 'match created >> * >> paid\nfilter MATCHED'

interface Call { query: string; opts: Record<string, unknown>; resolve(r: SolBatchResult): void; reject(e: unknown): void }
let calls: Call[]

const model = (): SolModelRow[] => [
  { label: null, gap: false, count: 2, kind: 'prefix', element: null, sourceStart: null, sourceEnd: null, medianOriginalMs: null, p90OriginalMs: null },
  { label: 'created', gap: false, count: 2, kind: 'tag', element: 0, sourceStart: 6, sourceEnd: 13, medianOriginalMs: null, p90OriginalMs: null },
  { label: null, gap: true, count: 2, kind: 'gap', element: 1, sourceStart: 17, sourceEnd: 18, medianOriginalMs: 1000, p90OriginalMs: 2000 },
  { label: 'paid', gap: false, count: 2, kind: 'tag', element: 2, sourceStart: 22, sourceEnd: 26, medianOriginalMs: null, p90OriginalMs: null },
  { label: null, gap: false, count: 2, kind: 'suffix', element: null, sourceStart: null, sourceEnd: null, medianOriginalMs: null, p90OriginalMs: null },
]

const seg = (kind: 'prefix' | 'tag' | 'gap' | 'suffix', label: string | null, element: number | null, from: number, to: number) =>
  ({ kind, label, element, from, to, count: to - from, firstTs: null, lastTs: null, originalMs: 0, replayedMs: 0 })

const result = (entityIds: string[] = ['e-1']): SolBatchResult => ({
  totalSequences: entityIds.length, matchedSequences: entityIds.length, model: entityIds.length ? model() : [],
  examples: entityIds.map((entityId) => ({
    entityId, events: ['created', 'x', 'paid'], tags: {}, matched: true, truncated: false,
    segments: [seg('tag', 'created', 0, 0, 1), seg('gap', null, 1, 1, 2), seg('tag', 'paid', 2, 2, 3)],
    timestamps: [], originalTotalMs: 1000, replayedTotalMs: 1000,
  })),
  originalTotalMs: 1000, replayedTotalMs: 1000, matchOperation: 0, next: [],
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
  vi.spyOn(cassettesApi, 'solExamples').mockImplementation((_t, query, opts) =>
    new Promise<SolBatchResult>((resolve, reject) => { calls.push({ query, opts: opts as Record<string, unknown>, resolve, reject }) }))
  vi.spyOn(streamsApi, 'create').mockImplementation(async (req) => ({ ...saved, ...req }) as StreamDefinition)
  vi.spyOn(streamsApi, 'update').mockImplementation(async (id, req) => ({ ...saved, ...req, id }) as StreamDefinition)
})
afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms) })

async function setup(stream: StreamDefinition | null = null) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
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
    [["it's", 'a.b', 'match', 'created', 'paid'], 'match created >> * >> paid\nfilter MATCHED'],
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
    expect(calls[0].opts).toMatchObject({ maxSequences: 500, exampleLimit: 25, speed: 1 })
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

  it('shows the empty text when the window has no sequences', async () => {
    await setup()
    await advance(300)
    await act(async () => { calls[0].resolve(result([])) })
    expect(screen.getByText('No sequences in this window')).toBeTruthy()
  })
})
