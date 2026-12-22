// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { createRef, type MutableRefObject } from 'react'
import { render, screen, waitFor, act, cleanup } from '@testing-library/react'
import { EditorView } from '@codemirror/view'
import { undo } from '@codemirror/commands'
import { forEachDiagnostic } from '@codemirror/lint'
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
