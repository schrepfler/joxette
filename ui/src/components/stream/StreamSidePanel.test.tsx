// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { useState } from 'react'
import { streamTimelineApi, type FilterChip, type StreamEvent, type StreamRecord } from '../../api/streamTimeline'
import { StreamSidePanel } from './StreamSidePanel'
import { buildTrace } from './streamLayout'
import { toggleValueChip } from './streamJsonLines'

const T = Date.UTC(2026, 0, 1, 12)
const ev = (offset: number, entity: StreamEvent['entity']): StreamEvent => ({
  topic: 'orders', partition: 0, offset, timestamp: new Date(T + offset * 1000).toISOString(), recordedAt: new Date(T + offset * 1000).toISOString(),
  key: `k${offset}`, messageType: 'Created', lane: 'orders', colour: null, entity, preview: null,
})
const WITH = ev(1, { type: 'order', id: 'o1' })
const WITH2 = ev(2, { type: 'order', id: 'o1' })
const WITHOUT = ev(3, null)
const RECORD: StreamRecord = {
  value: JSON.stringify({ status: 'PAID', amount: 99.5 }),
  headers: [{ key: 'trace-id', value: 'abc' }, { key: 'bad key', value: 'x' }],
}

let onToggle: (chip: FilterChip) => void
let onSelect: (e: StreamEvent) => void

/** A host that owns the filters and the selected event, as StreamTimeline does. */
function Host({ initial, initialFilters = [] }: { initial: StreamEvent; initialFilters?: FilterChip[] }) {
  const [event, setEvent] = useState(initial)
  const [filters, setFilters] = useState<FilterChip[]>(initialFilters)
  const trace = event.entity ? buildTrace([WITH, WITH2]) : []
  return (
    <>
      <button type="button" onClick={() => setEvent(WITH2)}>pick-with</button>
      <button type="button" onClick={() => setEvent(WITHOUT)}>pick-without</button>
      <StreamSidePanel event={event} source={{ kind: 'topics', topics: ['orders'] }} trace={trace} traceLoading={false}
        width={440} onWidth={() => {}} onClose={() => {}} filters={filters} onAddChip={() => {}}
        onToggleChip={chip => { onToggle(chip); setFilters(f => toggleValueChip(f, chip)) }}
        onSelect={e => { onSelect(e); setEvent(e) }} />
    </>
  )
}

function mount(initial: StreamEvent, initialFilters?: FilterChip[]) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={qc}><Host initial={initial} initialFilters={initialFilters} /></QueryClientProvider>)
}

beforeEach(() => {
  onToggle = vi.fn()
  onSelect = vi.fn()
  vi.spyOn(streamTimelineApi, 'eventRecord').mockResolvedValue(RECORD)
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  vi.useRealTimers()
})

describe('StreamSidePanel value buttons', () => {
  it('adds a dim chip, marks the value active, and removes the chip on a second click', async () => {
    mount(WITHOUT)
    const paid = await screen.findByRole('button', { name: '"PAID"' })
    expect(paid.getAttribute('aria-pressed')).toBe('false')
    fireEvent.click(paid)
    expect(onToggle).toHaveBeenLastCalledWith({ mode: 'dim', key: 'json:$.status', value: 'PAID' })
    await waitFor(() => expect(paid.className).toContain('on'))
    fireEvent.click(paid)
    await waitFor(() => expect(paid.className).not.toContain('on'))
  })

  it('marks a value active when a hide chip for it exists', async () => {
    mount(WITHOUT, [{ mode: 'hide', key: 'json:$.amount', value: '99.5' }])
    const amount = await screen.findByRole('button', { name: '99.5' })
    expect(amount.getAttribute('aria-pressed')).toBe('true')
  })

  it('makes allowlisted headers header chips', async () => {
    mount(WITHOUT)
    fireEvent.click(await screen.findByRole('button', { name: 'trace-id: abc' }))
    expect(onToggle).toHaveBeenLastCalledWith({ mode: 'dim', key: 'header:trace-id', value: 'abc' })
    expect(screen.queryByRole('button', { name: 'bad key: x' })).toBeNull()
    expect(screen.getByTestId('stream-headers').textContent).toContain('bad key: x')
  })

  it('shows the meta grid with microseconds and a muted none', async () => {
    mount({ ...WITHOUT, key: null, timestamp: '2026-01-01T12:00:03.123456Z' })
    const panel = await screen.findByTestId('stream-side-panel')
    expect(panel.textContent).toMatch(/:03\.123456/)
    expect(panel.querySelectorAll('.sv-none').length).toBeGreaterThan(0)
  })
})

describe('StreamSidePanel copy', () => {
  it('copies the record with the parsed value and says Copied, then resets', async () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    vi.stubGlobal('navigator', { ...navigator, clipboard: { writeText } })
    mount(WITHOUT)
    const copy = await screen.findByTestId('stream-copy-json')
    vi.useFakeTimers()
    await act(async () => { fireEvent.click(copy) })
    expect(copy.textContent).toBe('Copied')
    expect(JSON.parse(writeText.mock.calls[0][0] as string)).toEqual({
      topic: 'orders', partition: 0, offset: 3, timestamp: WITHOUT.timestamp, key: 'k3',
      headers: RECORD.headers, value: { status: 'PAID', amount: 99.5 },
    })
    await act(async () => { await vi.advanceTimersByTimeAsync(1400) })
    expect(copy.textContent).toBe('Copy JSON')
  })

  it('says Copy failed when the clipboard refuses', async () => {
    vi.stubGlobal('navigator', { ...navigator, clipboard: { writeText: vi.fn().mockRejectedValue(new Error('denied')) } })
    mount(WITHOUT)
    const copy = await screen.findByTestId('stream-copy-json')
    await act(async () => { fireEvent.click(copy) })
    expect(copy.textContent).toBe('Copy failed')
  })

  it('copies every trace event from the Trace tab', async () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    vi.stubGlobal('navigator', { ...navigator, clipboard: { writeText } })
    mount(WITH)
    fireEvent.click(screen.getByTestId('stream-tab-trace'))
    const copy = screen.getByTestId('stream-trace-copy')
    await act(async () => { fireEvent.click(copy) })
    expect(copy.textContent).toBe('Copied 2 events')
    expect((JSON.parse(writeText.mock.calls[0][0] as string) as StreamEvent[]).map(e => e.offset)).toEqual([1, 2])
  })
})

describe('StreamSidePanel tabs', () => {
  it('opens on the Message tab', async () => {
    mount(WITH)
    expect(screen.getByTestId('stream-tab-message').getAttribute('aria-selected')).toBe('true')
    expect(screen.getByRole('tabpanel').getAttribute('data-testid')).toBe('stream-panel-message')
    expect(await screen.findByRole('button', { name: '"PAID"' })).toBeTruthy()
    expect(screen.queryByTestId('stream-trace-step')).toBeNull()
  })

  it('hides the Trace tab without an entity and shows its count with one', () => {
    mount(WITHOUT)
    expect(screen.queryByRole('tablist')).toBeNull()
    expect(screen.queryByTestId('stream-tab-trace')).toBeNull()
    cleanup()
    mount(WITH)
    expect(screen.getByTestId('stream-tab-trace').textContent).toBe('Trace (2)')
  })

  it('switches tabs with the arrow keys and stops them reaching the window', () => {
    mount(WITH)
    const seen = vi.fn()
    const spy = (e: KeyboardEvent) => seen(e.defaultPrevented)
    window.addEventListener('keydown', spy)
    const message = screen.getByTestId('stream-tab-message')
    message.focus()
    fireEvent.keyDown(message, { key: 'ArrowRight' })
    const trace = screen.getByTestId('stream-tab-trace')
    expect(trace.getAttribute('aria-selected')).toBe('true')
    expect(document.activeElement).toBe(trace)
    expect(screen.getAllByTestId('stream-trace-step')).toHaveLength(2)
    fireEvent.keyDown(trace, { key: 'ArrowLeft' })
    expect(screen.getByTestId('stream-tab-message').getAttribute('aria-selected')).toBe('true')
    expect(seen).toHaveBeenCalledWith(true)
    expect(seen).not.toHaveBeenCalledWith(false)
    window.removeEventListener('keydown', spy)
  })

  it('keeps the Trace tab across events, and falls back to Message without an entity', () => {
    mount(WITH)
    fireEvent.click(screen.getByTestId('stream-tab-trace'))
    fireEvent.click(screen.getAllByTestId('stream-trace-step')[1])
    expect(onSelect).toHaveBeenCalledWith(WITH2)
    expect(screen.getByTestId('stream-tab-trace').getAttribute('aria-selected')).toBe('true')
    fireEvent.click(screen.getByText('pick-without'))
    expect(screen.queryByTestId('stream-tab-trace')).toBeNull()
    expect(screen.getByTestId('stream-panel-message')).toBeTruthy()
    fireEvent.click(screen.getByText('pick-with'))
    expect(screen.getByTestId('stream-tab-message').getAttribute('aria-selected')).toBe('true')
  })
})

describe('StreamSidePanel trace note', () => {
  it('m5: a truncated trace does not claim to be around the selected event', () => {
    const qc = new QueryClient()
    render(<QueryClientProvider client={qc}>
      <StreamSidePanel event={WITH} source={{ kind: 'topics', topics: ['orders'] }} trace={buildTrace([WITH, WITH2])} traceLoading={false} traceTruncated
        width={440} onWidth={() => {}} onClose={() => {}} filters={[]} onAddChip={() => {}} onToggleChip={() => {}} onSelect={() => {}} />
    </QueryClientProvider>)
    fireEvent.click(screen.getByTestId('stream-tab-trace'))
    const note = screen.getByTestId('stream-trace-truncated').textContent ?? ''
    expect(note).toContain('events near this one')
    expect(note).toContain('the trace is longer')
    expect(note).not.toContain('around')
  })
})
