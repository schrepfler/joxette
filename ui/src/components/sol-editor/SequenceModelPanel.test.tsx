// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { SolBatchResult, SolModelRow } from '../../api/client'
import { SequenceModelPanel } from './SequenceModelPanel'
import { STALE_REASON, type MenuContext } from './elementMenus'
import { timingEdit } from './solEdits'

afterEach(cleanup)

const QUERY = 'match search_page >> Gap1()* >> checkout'
const rows: SolModelRow[] = [
  { label: null, gap: false, count: 160, kind: 'prefix', element: null, sourceStart: null, sourceEnd: null, medianOriginalMs: null, p90OriginalMs: null, reached: 160, optional: true },
  { label: 'search_page', gap: false, count: 160, kind: 'tag', element: 1, sourceStart: 6, sourceEnd: 17, medianOriginalMs: null, p90OriginalMs: null, reached: 160, optional: false },
  { label: 'Gap1', gap: true, count: 160, kind: 'gap', element: 2, sourceStart: 21, sourceEnd: 28, medianOriginalMs: 3000, p90OriginalMs: 120000, reached: 160, optional: true },
  { label: null, gap: false, count: 160, kind: 'suffix', element: null, sourceStart: null, sourceEnd: null, medianOriginalMs: null, p90OriginalMs: null, reached: 160, optional: true },
]
const ctxOf = (over: Partial<MenuContext> = {}, model = rows): MenuContext => ({
  query: QUERY, resultQuery: QUERY, entityType: 'user', ...over,
  result: { totalSequences: 500, matchedSequences: 160, model, examples: [] } as unknown as SolBatchResult,
})

function setup(ctx = ctxOf()) {
  const onEdit = vi.fn()
  const onTiming = vi.fn()
  render(<SequenceModelPanel ctx={ctx} tagColors={{}} onEdit={onEdit} onTiming={onTiming} />)
  return { onEdit, onTiming }
}

describe('SequenceModelPanel', () => {
  it('lists rows in order with share and timing', () => {
    setup()
    const items = screen.getAllByRole('listitem').map((li) => li.textContent)
    expect(items[0]).toContain('Prefix')
    expect(items[1]).toContain('search_page')
    expect(items[2]).toContain('(gap)')
    expect(items[2]).toContain('~32%')
    expect(items[2]).toContain('median 3s · p90 2m')
    expect(items[3]).toContain('Suffix')
  })

  it('cuts, caps and offers from-here-on on a tag', () => {
    const { onEdit, onTiming } = setup()
    fireEvent.click(screen.getByLabelText('Cut gap 2'))
    expect(onEdit).toHaveBeenCalledWith(timingEdit(QUERY, { kind: 'gap', label: 'Gap1', sourceStart: 21, sourceEnd: 28 }, 'this', { kind: 'cut' }))
    fireEvent.click(screen.getByLabelText('Cap… gap 2'))
    expect(onTiming).toHaveBeenLastCalledWith({ kind: 'gap', label: 'Gap1', sourceStart: 21, sourceEnd: 28 }, 'this', 'cap')
    fireEvent.click(screen.getByLabelText('From here on… search_page'))
    expect(onTiming).toHaveBeenLastCalledWith(expect.objectContaining({ kind: 'tag' }), 'from-here')
    expect(screen.queryByLabelText('From here on… gap 2')).toBeNull()
  })

  it('targets PREFIX and SUFFIX even when stale; others are disabled with the reason', () => {
    const { onTiming } = setup(ctxOf({ resultQuery: 'match other' }))
    fireEvent.click(screen.getByLabelText('Cap… prefix'))
    expect(onTiming).toHaveBeenCalledWith('PREFIX', 'this', 'cap')
    const cut = screen.getByLabelText('Cut gap 2') as HTMLButtonElement
    expect(cut.getAttribute('aria-disabled')).toBe('true')
    expect(cut.disabled).toBe(false)
    expect(document.getElementById(cut.getAttribute('aria-describedby') ?? '')?.textContent).toBe(STALE_REASON)
    fireEvent.click(cut)
    fireEvent.click(screen.getByLabelText('Cap… gap 2'))
    expect(onTiming).toHaveBeenCalledTimes(1)
  })

  it('shows the empty text', () => {
    setup(ctxOf({}, []))
    expect(screen.getByText('No sequence matched — the model appears once one does')).toBeTruthy()
  })
})
