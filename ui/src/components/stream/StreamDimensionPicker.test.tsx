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

function Picker({ label, initial, optional = false, entityTypes = ['order'], matcherTypes, suggest, onChange }: {
  label: string; initial: LaneDimension | null; optional?: boolean; entityTypes?: string[]; matcherTypes?: string[]
  suggest: ReturnType<typeof headerKeys>; onChange(d: LaneDimension | null): void
}) {
  const [value, setValue] = useState<LaneDimension | null>(initial)
  return (
    <>
      <DimensionPicker label={label} value={value} optional={optional} entityTypes={entityTypes} matcherTypes={matcherTypes} fields={FIELDS}
        headerKeys={suggest} clearTo={optional ? null : 'topic'} onChange={d => { onChange(d); setValue(d) }} />
      <button type="button" onClick={() => setValue('partition')}>{`${label} elsewhere`}</button>
    </>
  )
}

const client = () => new QueryClient({ defaultOptions: { queries: { retry: false } } })
const mount = (el: ReactNode, qc = client()) => render(<QueryClientProvider client={qc}>{el}</QueryClientProvider>)
/** The search box; a chosen value shows as a pill, which is clicked first to swap the box in. */
const box = (label: string) => {
  if (!screen.queryByRole('combobox', { name: label })) fireEvent.click(pill(label))
  return screen.getByRole('combobox', { name: label }) as HTMLInputElement
}
const pill = (label: string) => screen.getByRole('button', { name: new RegExp(`^${label}: `) })
const pillText = (label: string) => pill(label).textContent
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
  it('offers a Matcher group, one option per matcher type, only when matcher types are given, and commits it', async () => {
    vi.useFakeTimers()
    const onChange = vi.fn()
    mount(<Picker label="Lanes" initial="topic" matcherTypes={['order']} suggest={headerKeys('a')} onChange={onChange} />)
    fireEvent.focus(box('Lanes'))
    await settle()
    expect(groups()).toEqual(['Basic', 'Entity', 'Matcher', 'JSON paths', 'Headers'])
    fireEvent.mouseDown(screen.getByRole('option', { name: /Matcher · order/ }))
    expect(onChange).toHaveBeenCalledWith('matcher:order')
    expect(pillText('Lanes')).toBe('Matcher · order')
  })

  it('has no Matcher group without matcher types, yet a matcher dimension already in use is shown and stays offered', async () => {
    vi.useFakeTimers()
    mount(<Picker label="Lanes" initial="matcher:order" suggest={headerKeys('a')} onChange={vi.fn()} />)
    expect(pillText('Lanes')).toBe('Matcher · order')
    fireEvent.focus(box('Lanes'))
    await settle()
    expect(groups()).toEqual(['Basic', 'Entity', 'Matcher', 'JSON paths', 'Headers'])
    cleanup()
    mount(<Picker label="Lanes" initial="topic" suggest={headerKeys('a')} onChange={vi.fn()} />)
    fireEvent.focus(box('Lanes'))
    await settle()
    expect(groups()).not.toContain('Matcher')
  })

  it('shows the current dimension and lists Basic, Entity, JSON path and Headers options on focus', async () => {
    vi.useFakeTimers()
    const suggest = headerKeys('a')
    mount(<Picker label="Lanes" initial="header:x-id" suggest={suggest} onChange={vi.fn()} />)
    expect(pillText('Lanes')).toBe('Header · x-id')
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
    expect(pillText('Lanes')).toBe('Header · trace-id')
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
    expect(pillText('Lanes')).toBe(dimensionLabel(expected))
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
      expect(pillText('Lanes')).toBe('Topic')
      expect(screen.queryByRole('combobox', { name: 'Lanes' })).toBeNull()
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
    expect(screen.queryByRole('button', { name: /^Colour: / })).toBeNull()   // None is no pill
    expect(box('Colour').value).toBe('')
  })

  it('follows a dimension changed elsewhere (M7), dropping unfinished text', () => {
    mount(<Picker label="Lanes" initial="topic" suggest={headerKeys('a')} onChange={vi.fn()} />)
    type('Lanes', 'head')
    fireEvent.click(screen.getByRole('button', { name: 'Lanes elsewhere' }))
    expect(pillText('Lanes')).toBe('Partition')
  })

  describe('pills', () => {
    it('names the pill and its × buttons', () => {
      mount(<>
        <Picker label="Colour" initial="messageType" optional suggest={headerKeys('a')} onChange={vi.fn()} />
        <Picker label="Lanes" initial="partition" suggest={headerKeys('a')} onChange={vi.fn()} />
      </>)
      expect(screen.getByRole('button', { name: 'Colour: Message type' }).textContent).toBe('Message type')
      expect(screen.getByRole('button', { name: 'Clear Colour' })).toBeTruthy()
      expect(screen.getByRole('button', { name: 'Lanes: Partition' })).toBeTruthy()
      expect(screen.getByRole('button', { name: 'Reset Lanes' })).toBeTruthy()
      expect(screen.queryByRole('combobox', { name: 'Colour' })).toBeNull()
    })

    it('× on Colour clears it; × on Lanes goes back to topic', () => {
      const colour = vi.fn()
      const lanes = vi.fn()
      mount(<>
        <Picker label="Colour" initial="messageType" optional suggest={headerKeys('a')} onChange={colour} />
        <Picker label="Lanes" initial="partition" suggest={headerKeys('a')} onChange={lanes} />
      </>)
      fireEvent.click(screen.getByRole('button', { name: 'Clear Colour' }))
      expect(colour).toHaveBeenCalledWith(null)
      expect(screen.queryByRole('button', { name: /^Colour: / })).toBeNull()
      expect(screen.getByRole('combobox', { name: 'Colour' })).toBeTruthy()
      fireEvent.click(screen.getByRole('button', { name: 'Reset Lanes' }))
      expect(lanes).toHaveBeenCalledWith('topic')
      expect(pillText('Lanes')).toBe('Topic')
    })

    it('clicking the pill opens the search with the whole list; Escape returns to the pill unchanged', () => {
      const onChange = vi.fn()
      mount(<Picker label="Lanes" initial="partition" suggest={headerKeys('a')} onChange={onChange} />)
      fireEvent.click(pill('Lanes'))
      const input = screen.getByRole('combobox', { name: 'Lanes' }) as HTMLInputElement
      expect(input.value).toBe('')
      expect(input.getAttribute('aria-expanded')).toBe('true')
      expect(labels()).toContain('Topic')
      fireEvent.keyDown(input, { key: 'Escape' })
      expect(screen.queryByRole('combobox', { name: 'Lanes' })).toBeNull()
      expect(pillText('Lanes')).toBe('Partition')
      expect(onChange).not.toHaveBeenCalled()
    })

    it('Backspace on an empty search box clears like ×', () => {
      const onChange = vi.fn()
      mount(<Picker label="Colour" initial="messageType" optional suggest={headerKeys('a')} onChange={onChange} />)
      fireEvent.click(pill('Colour'))
      fireEvent.keyDown(screen.getByRole('combobox', { name: 'Colour' }), { key: 'Backspace' })
      expect(onChange).toHaveBeenCalledWith(null)
      expect(screen.queryByRole('button', { name: /^Colour: / })).toBeNull()
    })

    it('hides Reset on Lanes while it is already the default', () => {
      mount(<Picker label="Lanes" initial="topic" suggest={headerKeys('a')} onChange={vi.fn()} />)
      expect(pillText('Lanes')).toBe('Topic')
      expect(screen.queryByRole('button', { name: 'Reset Lanes' })).toBeNull()
    })

    it('× and Backspace on Colour move focus to the search box', () => {
      mount(<Picker label="Colour" initial="messageType" optional suggest={headerKeys('a')} onChange={vi.fn()} />)
      fireEvent.click(screen.getByRole('button', { name: 'Clear Colour' }))
      expect(document.activeElement).toBe(screen.getByRole('combobox', { name: 'Colour' }))
      cleanup()
      mount(<Picker label="Colour" initial="messageType" optional suggest={headerKeys('a')} onChange={vi.fn()} />)
      fireEvent.click(pill('Colour'))
      fireEvent.keyDown(screen.getByRole('combobox', { name: 'Colour' }), { key: 'Backspace' })
      expect(document.activeElement).toBe(screen.getByRole('combobox', { name: 'Colour' }))
    })

    it('Backspace with text typed only edits the text', () => {
      const onChange = vi.fn()
      mount(<Picker label="Colour" initial="messageType" optional suggest={headerKeys('a')} onChange={onChange} />)
      type('Colour', 'x')
      fireEvent.keyDown(box('Colour'), { key: 'Backspace' })
      expect(onChange).not.toHaveBeenCalled()
    })
  })
})
