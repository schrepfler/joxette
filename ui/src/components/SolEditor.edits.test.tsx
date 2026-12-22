// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { createRef, type MutableRefObject } from 'react'
import { render, screen, waitFor, act, cleanup } from '@testing-library/react'
import { EditorView, runScopeHandlers } from '@codemirror/view'
import { undo } from '@codemirror/commands'
import { acceptCompletion, completionStatus, currentCompletions, startCompletion } from '@codemirror/autocomplete'
import { forEachDiagnostic } from '@codemirror/lint'
import type { SolHints } from '../api/client'
import { SolEditor, type SolEditorHandle, type SolServerError } from './SolEditor'

// jsdom lacks layout APIs CodeMirror measures with
Range.prototype.getClientRects = () => ({ length: 0, item: () => null, [Symbol.iterator]: function* () {} }) as unknown as DOMRectList
Range.prototype.getBoundingClientRect = () => new DOMRect(0, 0, 0, 0)

afterEach(cleanup)

const DOC = 'match home >> * >> checkout'

function view(): EditorView {
  const root = screen.getByTestId('sol-editor')
  return EditorView.findFromDOM(root.querySelector('.cm-editor') as HTMLElement)!
}

function diagnostics(): Array<{ from: number; to: number; severity: string; message: string }> {
  const out: Array<{ from: number; to: number; severity: string; message: string }> = []
  const st = view().state
  forEachDiagnostic(st, (d, from, to) => out.push({ from, to, severity: d.severity, message: d.message }))
  return out
}

describe('SolEditor handle', () => {
  it('applies changes as one transaction and one undo step', () => {
    const ref = createRef<SolEditorHandle>() as MutableRefObject<SolEditorHandle | null>
    const onChange = vi.fn()
    render(<SolEditor value={DOC} onChange={onChange} editorRef={ref} />)
    act(() => {
      ref.current!.apply([
        { from: 14, to: 15, insert: 'Gap1()*' },
        { from: 27, to: 27, insert: '\nset Gap1.pace = 0s' },
      ])
    })
    const combined = 'match home >> Gap1()* >> checkout\nset Gap1.pace = 0s'
    expect(onChange).toHaveBeenCalledTimes(1)
    expect(onChange).toHaveBeenCalledWith(combined)
    expect(view().state.doc.toString()).toBe(combined)
    act(() => { undo(view()) })
    expect(view().state.doc.toString()).toBe(DOC)
  })
})

describe('SolEditor handle, not undoable', () => {
  it('leaves nothing to undo', () => {
    const ref = createRef<SolEditorHandle>() as MutableRefObject<SolEditorHandle | null>
    const onChange = vi.fn()
    render(<SolEditor value={DOC} onChange={onChange} editorRef={ref} />)
    act(() => { ref.current!.apply([{ from: 6, to: 10, insert: 'start' }], { undoable: false }) })
    expect(onChange).toHaveBeenCalledWith('match start >> * >> checkout')
    act(() => { undo(view()) })
    expect(view().state.doc.toString()).toBe('match start >> * >> checkout')
  })
})

describe('SolEditor server error', () => {
  const renderWith = (serverError: SolServerError | null) => {
    const r = render(<SolEditor value={DOC} onChange={() => {}} serverError={serverError} />)
    return r
  }

  it('shows one error at the position, and clears it', async () => {
    const { rerender } = renderWith({ message: 'Expected >>', position: 6 })
    await waitFor(() => expect(diagnostics()).toHaveLength(1))
    expect(diagnostics()[0]).toMatchObject({ from: 6, severity: 'error', message: 'Expected >>' })
    rerender(<SolEditor value={DOC} onChange={() => {}} serverError={null} />)
    await waitFor(() => expect(diagnostics()).toHaveLength(0))
  })

  it('keeps local diagnostics alongside the server error', async () => {
    render(<SolEditor value="match home >> (" onChange={() => {}} serverError={{ message: 'Expected >>', position: 6 }} />)
    await waitFor(() => expect(diagnostics()).toHaveLength(2), { timeout: 3000 })
    expect(diagnostics().map(d => d.message).sort()).toEqual(["Expected >>", "Unclosed '('"])
  })

  it('puts a null position at 0-0', async () => {
    renderWith({ message: 'boom', position: null })
    await waitFor(() => expect(diagnostics()).toHaveLength(1))
    expect(diagnostics()[0]).toMatchObject({ from: 0, to: 0 })
  })
})

describe('SolEditor tag colours', () => {
  it('colours the tokens that are the name, not text that contains it', () => {
    const color = { strong: '#111111', wash: '#eeeeee' }
    const doc = "match 'orders.events' >> A('it''s') // A\nset A.x = 'orders.events A' // orders.events"
    render(<SolEditor value={doc} onChange={() => {}} tagColors={{ 'orders.events': color, A: color, "it's": color }} />)
    const marked = [...screen.getByTestId('sol-editor').querySelectorAll('.cm-line [style*="border-bottom"]')].map(e => e.textContent)
    expect(marked).toEqual(['orders.events', 'A', "it''s", 'A'])
  })
})

describe('SolEditor hints', () => {
  const HINTS: SolHints = {
    sampledPerEvent: 200, eventsCut: false,
    events: [{ name: 'home', sampled: 200, fields: [
      { name: 'plan', kind: 'text', indexed: false, present: 1, distinct: 1, values: [{ value: 'pro', count: 200 }] },
    ] }],
  }
  const START = 'match A(home)\nfilter A.'
  const noop = () => {}
  const TYPES = ['home']
  const el = (hints?: SolHints) => <SolEditor value={START} onChange={noop} messageTypes={TYPES} fieldPaths={['$.value.old']} hints={hints} />
  const typeAtEnd = (text: string) => act(() => {
    const at = view().state.doc.length
    view().dispatch({ changes: { from: at, insert: text }, selection: { anchor: at + text.length }, userEvent: 'input.type' })
  })
  const labels = () => currentCompletions(view().state).map(c => c.label)

  it('arriving, changing or failing, they keep the text, the cursor, the undo history and an open list', async () => {
    const { rerender } = render(el())
    act(() => view().focus())
    typeAtEnd('o')
    await waitFor(() => expect(completionStatus(view().state)).toBe('active'))
    const [before, open] = [view(), labels()]
    expect(open).toEqual(['old'])
    for (const hints of [HINTS, { ...HINTS, eventsCut: true }, undefined, HINTS]) {
      rerender(el(hints))
      expect(view()).toBe(before)
      expect(view().state.doc.toString()).toBe(`${START}o`)
      expect(view().state.selection.main.head).toBe(START.length + 1)
      expect(completionStatus(view().state)).toBe('active')
      expect(labels()).toEqual(open)
    }
    act(() => { undo(view()) })
    expect(view().state.doc.toString()).toBe(START)
  })

  it.each([[undefined, 1], ['2026-12-12T12:00:00Z', 0]])('without events, recordedFrom %s leaves %i unknown-event warnings', async (recordedFrom, count) => {
    render(<SolEditor value="match nope >> (" onChange={noop} messageTypes={TYPES} hints={{ ...HINTS, events: [], recordedFrom }} />)
    // the unclosed bracket shows that the linter ran
    await waitFor(() => expect(diagnostics().some(d => d.severity === 'error')).toBe(true), { timeout: 3000 })
    expect(diagnostics().filter(d => d.message.startsWith('Unknown event'))).toHaveLength(count)
  })

  it('are used by the next completion, and a pick is one undo step', async () => {
    const { rerender } = render(el())
    rerender(el(HINTS))
    act(() => { view().focus(); view().dispatch({ selection: { anchor: START.length } }) })
    typeAtEnd('pl')
    act(() => { startCompletion(view()) })
    await waitFor(() => expect(labels()).toEqual(['plan']))
    await new Promise(r => setTimeout(r, 100)) // CodeMirror ignores Enter just after a list opens
    act(() => { acceptCompletion(view()) })
    expect(view().state.doc.toString()).toBe('match A(home)\nfilter A[0].plan')
    expect(view().state.selection.main.head).toBe(view().state.doc.length)
    act(() => { undo(view()) })
    expect(view().state.doc.toString()).toBe(`${START}pl`)
  })

  describe('and Enter', () => {
    const value = (value: string | number | boolean) => ({ value, count: 9 })
    const field = (name: string, kind: 'text' | 'number' | 'boolean', ...values: ReturnType<typeof value>[]) =>
      ({ name, kind, indexed: false, present: 1, distinct: values.length, values })
    const VALUES: SolHints = { ...HINTS, events: [{ name: 'home', sampled: 200, fields: [
      field('amount', 'number', value(12.5), value(100), value(-15)), field('plan', 'text', value('pro plus'), value('true story')),
      field('paid', 'boolean', value(true), value(false)),
    ] }] }
    const wait = (ms: number) => act(async () => { await new Promise(r => setTimeout(r, ms)) })
    /** Types `head`, waits for its list, then types `rest` key by key and presses Enter `pause` ms later. */
    async function typeAndEnter(head: string, rest: string, pause: number) {
      render(<SolEditor value={'match A(home)\nfilter '} onChange={noop} messageTypes={TYPES} hints={VALUES}
        indexFields={[{ name: 'ix_t12', type: 'long', source: 'key', expression: '$', topics: [] }]} />)
      act(() => view().focus())
      typeAtEnd(head)
      await waitFor(() => expect(completionStatus(view().state)).toBe('active'))
      await wait(100) // Enter is ignored just after a list opens
      for (const key of rest) {
        typeAtEnd(key)
        await wait(pause)
      }
      act(() => { runScopeHandlers(view(), new KeyboardEvent('keydown', { key: 'Enter', keyCode: 13 }), 'editor') })
      return view().state.doc.toString().replace('match A(home)\nfilter ', '')
    }

    it.each([
      ['A[0].amount = ', '1'], ['A[0].amount = ', '12'], ['A[0].amount = ', '12.5'], ['A[0].amount = ', '2.5'], ['A[0].amount = ', '-1'],
      ['A[0].amount in (', '1'], ['A[0].paid = ', 'true'], ['A[0].plan = ', 'true'], ['A[0].plan = ', "'pro'"], ['A[0].plan = ', "'x'"],
    ].flatMap(([head, rest]) => [[head, rest, 0], [head, rest, 250]] as [string, string, number][]))(
      'keep the complete value %s%s (%i ms a key)', async (head, rest, pause) => {
        expect((await typeAndEnter(head, rest, pause)).trimEnd()).toBe(head + rest)
      })

    it.each([
      ['A[0].amount = ', '', 'A[0].amount = 12.5'], ['A[0].amount = ', '-', 'A[0].amount = -15'], ['A[0].plan = ', 'pro', "A[0].plan = 'pro plus'"],
      ['A[0].plan = ', "'pr", "A[0].plan = 'pro plus'"],
    ])('pick a value for the unfinished %s%s', async (head, rest, expected) => {
      expect(await typeAndEnter(head, rest, 250)).toBe(expected)
    })
  })

  it('survive a rebuild of the editor, and their notes come and go with them', async () => {
    const value = 'match A(home)\nfilter A[0].nope = 1'
    const page = (hints: SolHints | undefined, dark: boolean) => <SolEditor value={value} onChange={noop} messageTypes={TYPES} hints={hints} dark={dark} />
    const { rerender } = render(page(undefined, false))
    rerender(page(HINTS, false))
    await waitFor(() => expect(diagnostics()).toMatchObject([{ severity: 'info' }]), { timeout: 3000 })
    rerender(page(HINTS, true))
    await waitFor(() => expect(diagnostics()).toMatchObject([{ severity: 'info' }]), { timeout: 3000 })
    rerender(page(undefined, true))
    await waitFor(() => expect(diagnostics()).toEqual([]), { timeout: 3000 })
  })
})
