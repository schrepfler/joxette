// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { useState, type ReactNode } from 'react'
import type { FieldsResponse, LaneDimension } from '../../api/streamTimeline'
import { SUGGEST_DEBOUNCE_MS } from './StreamCombobox'
import { DimensionPicker } from './StreamDimensionPicker'
import { dimensionLabel, type ComboOption, type HeaderKeySuggest } from './streamSuggest'

const FIELDS: FieldsResponse = {
  entityTypes: ['order'], messageTypes: true, sampled: 10,
  paths: [{ path: '$.status', present: 0.9, distinct: 3, sampleValues: ['PAID'] }],
}

/** A header-key suggest over two keys, case-insensitive like the server, with its own scope. */
function headerKeys(scope: string) {
  const fn = vi.fn(async (text: string, _signal: AbortSignal): Promise<ComboOption[]> =>
    ['status-code', 'trace-id'].filter(k => k.includes(text.toLowerCase()))
      .map(k => ({ value: `header:${k}`, label: k, group: 'Headers', hint: '50% · 2 values' })))
  return Object.assign(fn, { scope, sourceScope: scope })
}

function Picker({ label, initial, optional = false, entityTypes = ['order'], suggest, onChange }: {
  label: string; initial: LaneDimension | null; optional?: boolean; entityTypes?: string[]
  suggest: ReturnType<typeof headerKeys>; onChange(d: LaneDimension | null): void
}) {
  const [value, setValue] = useState<LaneDimension | null>(initial)
  return (
    <>
      <DimensionPicker label={label} value={value} optional={optional} entityTypes={entityTypes} fields={FIELDS}
        headerKeys={suggest} onChange={d => { onChange(d); setValue(d) }} />
      <button type="button" onClick={() => setValue('partition')}>{`${label} elsewhere`}</button>
    </>
  )
}

const client = () => new QueryClient({ defaultOptions: { queries: { retry: false } } })
const mount = (el: ReactNode, qc = client()) => render(<QueryClientProvider client={qc}>{el}</QueryClientProvider>)
const box = (label: string) => screen.getByRole('combobox', { name: label }) as HTMLInputElement
/** Each option's label (its first text node), in list order. */
const labels = () => screen.queryAllByRole('option').map(o => o.childNodes[0].textContent)
const groups = () => [...document.querySelectorAll('.sv-combo-group')].map(g => g.textContent)
/** Lets the 200 ms debounce run and TanStack Query deliver (on a zero-delay timer, faked too). */
async function settle() {
  await act(async () => { await vi.advanceTimersByTimeAsync(SUGGEST_DEBOUNCE_MS) })
  await act(async () => { await vi.advanceTimersByTimeAsync(0) })
}
const type = (label: string, text: string) => {
  fireEvent.focus(box(label))
  fireEvent.change(box(label), { target: { value: text } })
}

afterEach(() => { cleanup(); vi.useRealTimers() })

describe('DimensionPicker', () => {
  it('shows the current dimension and lists Basic, Entity, JSON path and Headers options on focus', async () => {
    vi.useFakeTimers()
    const suggest = headerKeys('a')
    mount(<Picker label="Lanes" initial="header:x-id" suggest={suggest} onChange={vi.fn()} />)
    expect(box('Lanes').value).toBe('Header · x-id')
    fireEvent.focus(box('Lanes'))
    await settle()
    expect(groups()).toEqual(['Basic', 'Entity', 'JSON paths', 'Headers'])
    expect(labels()).toEqual(['Topic', 'Partition', 'Message type', 'Entity · order', '$.status', 'status-code', 'trace-id'])
    expect(suggest).toHaveBeenCalledWith('', expect.anything())   // the shown label is not a search
  })

  it('filters by the typed text case-insensitively and searches header keys only after the debounce', async () => {
    vi.useFakeTimers()
    const suggest = headerKeys('a')
    mount(<Picker label="Lanes" initial="topic" suggest={suggest} onChange={vi.fn()} />)
    type('Lanes', 'S')
    fireEvent.change(box('Lanes'), { target: { value: 'ST' } })
    fireEvent.change(box('Lanes'), { target: { value: 'STAT' } })
    await settle()
    expect(suggest.mock.calls.map(c => c[0]).filter(t => t !== '')).toEqual(['STAT'])
    expect(labels()).toEqual(['$.status', 'status-code'])
  })

  it('scopes the header suggestions: two pickers with different scopes never share a cached answer', async () => {
    vi.useFakeTimers()
    const a = headerKeys('panel-a')
    const b = headerKeys('panel-b')
    mount(<>
      <Picker label="Lanes" initial="topic" suggest={a} onChange={vi.fn()} />
      <Picker label="Colour" initial={null} optional suggest={b} onChange={vi.fn()} />
    </>)
    for (const label of ['Lanes', 'Colour']) {
      type(label, 'tr')
      await settle()
    }
    expect(a).toHaveBeenLastCalledWith('tr', expect.anything())
    expect(b).toHaveBeenLastCalledWith('tr', expect.anything())
  })

  it.each(['$.st', 'json:x', 'entity:o', 'Topic', 'JSON · $.x'])('sends no header search for %j', async text => {
    vi.useFakeTimers()
    const suggest = headerKeys('a')
    mount(<Picker label="Lanes" initial="partition" suggest={suggest} onChange={vi.fn()} />)
    type('Lanes', text)
    await settle()
    expect(suggest.mock.calls.map(c => c[0]).filter(t => t !== '')).toEqual([])
    expect(groups()).not.toContain('Headers')
  })

  it('stat, header:stat and Header · stat share one header search; Lanes and Colour share the empty one', async () => {
    vi.useFakeTimers()
    const suggest = headerKeys('a')
    const qc = client()
    mount(<>
      <Picker label="Lanes" initial="topic" suggest={suggest} onChange={vi.fn()} />
      <Picker label="Colour" initial={null} optional suggest={suggest} onChange={vi.fn()} />
    </>, qc)
    for (const label of ['Lanes', 'Colour']) {
      fireEvent.focus(box(label))
      await settle()
    }
    for (const text of ['stat', 'header:stat', 'Header · stat']) {
      type('Lanes', text)
      await settle()
    }
    expect(suggest.mock.calls.map(c => c[0])).toEqual(['', 'stat'])
    expect(labels()).toContain('status-code')
  })

  it('keeps the header options while only the window moves, never across a source change', async () => {
    vi.useFakeTimers()
    const first: HeaderKeySuggest = Object.assign(headerKeys('a|w1'), { sourceScope: 'a' })
    const qc = client()
    const view = (s: HeaderKeySuggest) => (
      <QueryClientProvider client={qc}>
        <DimensionPicker label="Lanes" value="topic" optional={false} entityTypes={[]} fields={FIELDS} headerKeys={s} onChange={vi.fn()} />
      </QueryClientProvider>
    )
    const r = render(view(first))
    fireEvent.focus(box('Lanes'))
    await settle()
    expect(labels()).toContain('status-code')
    const pending = () => vi.fn((_t: string, _s: AbortSignal) => new Promise<ComboOption[]>(() => {}))
    r.rerender(view(Object.assign(pending(), { scope: 'a|w2', sourceScope: 'a' })))
    await settle()
    expect(labels()).toContain('status-code')   // the next minute's keys are loading: the last ones stay
    r.rerender(view(Object.assign(pending(), { scope: 'b|w2', sourceScope: 'b' })))
    await settle()
    expect(labels()).not.toContain('status-code')
  })

  it('picking an option commits it', async () => {
    const onChange = vi.fn()
    mount(<Picker label="Lanes" initial="topic" suggest={headerKeys('a')} onChange={onChange} />)
    fireEvent.focus(box('Lanes'))
    fireEvent.mouseDown(await screen.findByRole('option', { name: /trace-id/ }))
    expect(onChange).toHaveBeenCalledWith('header:trace-id')
    expect(box('Lanes').value).toBe('Header · trace-id')
  })

  it.each([
    ['header:x-trace', 'header:x-trace'], ['$.a.b', 'json:$.a.b'], ['partition', 'partition'], ['message type', 'messageType'],
    ['entity:order', 'entity:order'],
  ] as const)('Enter commits the free text %j as %s', (text, expected) => {
    const onChange = vi.fn()
    mount(<Picker label="Lanes" initial="topic" suggest={headerKeys('a')} onChange={onChange} />)
    type('Lanes', text)
    fireEvent.keyDown(box('Lanes'), { key: 'Enter' })
    expect(onChange).toHaveBeenCalledWith(expected)
    expect(box('Lanes').value).toBe(dimensionLabel(expected))
  })

  it.each(['header:bad key', 'json:status', 'entity:customer', 'key'])(
    'rejects %j: aria-invalid, nothing committed, and blur shows the dimension again', text => {
      const onChange = vi.fn()
      mount(<Picker label="Lanes" initial="topic" suggest={headerKeys('a')} onChange={onChange} />)
      type('Lanes', text)
      fireEvent.keyDown(box('Lanes'), { key: 'Enter' })
      expect(box('Lanes').getAttribute('aria-invalid')).toBe('true')
      expect(onChange).not.toHaveBeenCalled()
      fireEvent.blur(box('Lanes'))
      expect(box('Lanes').value).toBe('Topic')
      expect(box('Lanes').getAttribute('aria-invalid')).toBeNull()
    })

  it('Colour offers None and only the entity types it is given', () => {
    const onChange = vi.fn()
    mount(<Picker label="Colour" initial="topic" optional entityTypes={['order']} suggest={headerKeys('a')} onChange={onChange} />)
    fireEvent.focus(box('Colour'))
    expect(labels()[0]).toBe('None')
    expect(labels().filter(l => l?.startsWith('Entity ·'))).toEqual(['Entity · order'])
    type('Colour', 'none')
    fireEvent.keyDown(box('Colour'), { key: 'Enter' })
    expect(onChange).toHaveBeenCalledWith(null)
    expect(box('Colour').value).toBe('None')
  })

  it('follows a dimension changed elsewhere (M7), dropping unfinished text', () => {
    mount(<Picker label="Lanes" initial="topic" suggest={headerKeys('a')} onChange={vi.fn()} />)
    type('Lanes', 'head')
    fireEvent.click(screen.getByRole('button', { name: 'Lanes elsewhere' }))
    expect(box('Lanes').value).toBe('Partition')
  })
})
