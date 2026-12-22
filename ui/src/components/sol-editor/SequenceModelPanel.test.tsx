// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { SolBatchResult, SolModelRow } from '../../api/client'
import { SequenceModelPanel } from './SequenceModelPanel'
import { STALE_REASON, type MenuContext } from './elementMenus'
import { timingEdit } from './solEdits'
import type { StepHighlight } from '../stream/sequenceLayout'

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

function setup(ctx = ctxOf(), highlight: StepHighlight | null = null) {
  const onEdit = vi.fn()
  const onTiming = vi.fn()
  const onHighlight = vi.fn()
  render(<SequenceModelPanel ctx={ctx} tagColors={{}} onEdit={onEdit} onTiming={onTiming} highlight={highlight} onHighlight={onHighlight} />)
  return { onEdit, onTiming, onHighlight }
}

describe('SequenceModelPanel', () => {
  it('lists All, the rows and Matched in order with reach, share of matches and timing', () => {
    setup()
    const items = screen.getAllByRole('listitem').map((li) => li.textContent)
    expect(items).toHaveLength(6)
    expect(items[0]).toContain('All')
    expect(items[0]).toContain('100%')
    expect(items[0]).toContain('500')
    expect(items[1]).toContain('Prefix')
    expect(items[2]).toContain('search_page')
    expect(items[3]).toContain('Gap1')
    expect(items[3]).toContain('in 100% of matches')
    expect(items[3]).toContain('median 3s · p90 2m')
    expect(items[4]).toContain('Suffix')
    expect(items[5]).toContain('Matched')
    expect(items[5]).toContain('32%')
    expect(screen.getByRole('list', { name: 'Sequence model' })).toBeTruthy()
  })

  const dropOff = (matched: number): MenuContext => {
    const r = (label: string | null, kind: SolModelRow['kind'], count: number, reached: number): SolModelRow => ({
      ...rows[1], label, kind, gap: kind === 'gap', count, reached, optional: kind !== 'tag',
    })
    const model = [r(null, 'prefix', 96, 500), r('A', 'tag', matched, 355), r(null, 'gap', matched ? 74 : 0, 355),
      r('B', 'tag', matched, 130), r(null, 'suffix', 0, matched)]
    const ctx = ctxOf({}, model)
    return { ...ctx, result: { ...ctx.result, matchedSequences: matched } }
  }

  it('shows the reach, count and largest drop of a step, and only the share on a step that allows zero events', () => {
    setup(dropOff(120))
    const items = screen.getAllByRole('listitem')
    expect(items[4].textContent).toContain('26%')
    expect(items[4].textContent).toContain('130')
    expect(items[4].textContent).toContain('(\u221245 pts)')
    expect(items.filter((li) => li.textContent?.includes('pts'))).toHaveLength(1)
    expect(items[3].textContent).toContain('Unnamed')
    expect(items[3].textContent).toContain('in 62% of matches')
    expect(items[3].textContent?.replace('in 62% of matches', '')).not.toContain('%')
  })

  it('renders the chain when nothing matched', () => {
    setup(dropOff(0))
    const list = screen.getByRole('list', { name: 'Sequence model' })
    expect(screen.getAllByRole('listitem')).toHaveLength(7)
    expect(list.textContent).not.toContain('NaN')
    expect(list.textContent).not.toContain('of matches')
  })

  const WHY = "These sequences had every step but don't count as matched: the if condition, the end of the pattern, an empty match or another operation ruled them out"

  it('says why Matched is below the last step', () => {
    setup(dropOff(120))
    const matched = screen.getAllByRole('listitem').at(-1)!
    expect(matched.getAttribute('title')).toBe(WHY)
    const description = document.getElementById(matched.getAttribute('aria-describedby') ?? '')
    expect(description?.textContent).toBe(WHY)
    expect(description?.className).toBe('sv-visually-hidden')
  })

  it('has no explanation when Matched equals the last step', () => {
    setup(dropOff(130))
    expect(screen.getAllByRole('listitem').at(-1)!.getAttribute('title')).toBeNull()
    expect(screen.queryByText(WHY)).toBeNull()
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

  it.each([
    [500, 'Add a match to the query to see its steps'],
    [0, 'No sequences in this window'],
  ])('shows the empty text with %i sequences scanned', (totalSequences, text) => {
    const ctx = ctxOf({}, [])
    setup({ ...ctx, result: { ...ctx.result, totalSequences } })
    expect(screen.getByText(text)).toBeTruthy()
  })

  const stepButton = (name: string) => screen.getByRole('button', { name })

  it.each([['Prefix', 'prefix'], ['search_page', 1], ['Gap1', 2], ['Suffix', 'suffix']] as const)(
    'the name %s toggles its highlight', (name, step) => {
      const off = setup()
      expect(stepButton(name).getAttribute('aria-pressed')).toBe('false')
      fireEvent.click(stepButton(name))
      expect(off.onHighlight).toHaveBeenCalledWith(step)
      cleanup()
      const on = setup(ctxOf(), step)
      expect(screen.getAllByRole('button', { pressed: true })).toEqual([stepButton(name)])
      fireEvent.click(stepButton(name))
      expect(on.onHighlight).toHaveBeenCalledWith(null)
    })

  it('All and Matched have no button', () => {
    setup()
    expect(screen.queryByRole('button', { name: 'All' })).toBeNull()
    expect(screen.queryByRole('button', { name: 'Matched' })).toBeNull()
  })

  it('Escape inside the panel clears the highlight; elsewhere, or without one, it does nothing', () => {
    const { onHighlight } = setup(ctxOf(), 1)
    fireEvent.keyDown(document.body, { key: 'Escape' })
    expect(onHighlight).not.toHaveBeenCalled()
    fireEvent.keyDown(screen.getByLabelText('Cut gap 2'), { key: 'Escape' })
    expect(onHighlight).toHaveBeenCalledWith(null)
    cleanup()
    const none = setup()
    fireEvent.keyDown(stepButton('Gap1'), { key: 'Escape' })
    expect(none.onHighlight).not.toHaveBeenCalled()
  })

  it('keeps names in a fixed, truncating column so the bars line up, with the full name in the title', () => {
    const long = 'search_page_with_a_very_long_name'
    setup(ctxOf({}, [{ ...rows[1], label: 'a' }, { ...rows[1], label: long }]))
    const short = screen.getByText('a').style
    const full = screen.getByText(long)
    expect(short.width).not.toBe('')
    expect(full.style.width).toBe(short.width)
    expect(full.style.flex).toBe(screen.getByText('a').style.flex)
    expect(full.style.textOverflow).toBe('ellipsis')
    expect(full.style.overflow).toBe('hidden')
    expect(full.style.whiteSpace).toBe('nowrap')
    expect(full.getAttribute('title')).toBe(long)
  })

  const lines = (li: HTMLElement) => [li.querySelector<HTMLElement>('[data-line="1"]')!, li.querySelector<HTMLElement>('[data-line="2"]')] as const

  it('puts name, reach and loss on a first line that never wraps, timing and actions on a second', () => {
    setup(dropOff(120))
    const [, , a, gap, b] = screen.getAllByRole('listitem')
    const [bFirst, bSecond] = lines(b)
    expect(bFirst.style.flexWrap).toBe('nowrap')
    expect(bFirst.textContent).toMatch(/^B26%.*130\(\u221245 pts\)$/)
    expect(bFirst.querySelectorAll('button')).toHaveLength(1)
    expect(bSecond!.querySelector('[aria-label="Cap… B"]')).not.toBeNull()
    expect(lines(gap)[0].textContent).toBe('Unnamedin 62% of matches')
    expect(lines(a)[0].textContent).toContain('A71%')
  })

  it('puts the timing first on the second line, the buttons right after it and only they wrap', () => {
    setup()
    const [first, second] = lines(screen.getAllByRole('listitem')[3])
    expect(first.textContent).not.toContain('median')
    const [timing, buttons] = Array.from(second!.children) as HTMLElement[]
    expect(timing.textContent).toBe('median 3s · p90 2m')
    expect(timing.style.whiteSpace).toBe('nowrap')
    expect(second!.style.flexWrap).toBe('nowrap')
    expect(buttons.style.flexWrap).toBe('wrap')
    expect(buttons.style.marginLeft).toBe('')
    expect(buttons.querySelectorAll('button')).toHaveLength(3)
    expect(second!.style.paddingLeft).not.toBe('')
  })

  it('has no second line without timing or actions, and no hidden button to hold a column', () => {
    setup()
    const items = screen.getAllByRole('listitem')
    expect(lines(items[0])[1]).toBeNull()
    expect(lines(items.at(-1)!)[1]).toBeNull()
    expect(items[3].textContent).not.toContain('From here on…')
  })

  it('says what the numbers are to screen readers', () => {
    setup(dropOff(120))
    const b = screen.getAllByRole('listitem')[4]
    expect(b.textContent).toContain('26% of scanned sequences, 130')
    const hidden = screen.getAllByText(/of scanned sequences,/)[0]
    expect(hidden.className).toBe('sv-visually-hidden')
  })

  it('has no heading and live highlight buttons by default', () => {
    setup()
    expect(screen.queryByTestId('model-extent')).toBeNull()
    expect(screen.getByRole('button', { name: 'search_page' }).hasAttribute('aria-disabled')).toBe(false)
  })

  it('says its extent and disables the highlight with a reason', () => {
    const onHighlight = vi.fn()
    render(<SequenceModelPanel ctx={ctxOf()} tagColors={{}} onEdit={() => {}} onTiming={() => {}} highlight={null} onHighlight={onHighlight}
      extentNote="first 500 scanned" highlightOff="No events here" />)
    expect(screen.getByTestId('model-extent').textContent).toContain('first 500 scanned')
    const step = screen.getByRole('button', { name: 'search_page' })
    expect(step.getAttribute('aria-disabled')).toBe('true')
    expect(document.getElementById(step.getAttribute('aria-describedby')!)!.textContent).toBe('No events here')
    fireEvent.click(step)
    fireEvent.keyDown(step, { key: 'Escape' })
    expect(onHighlight).not.toHaveBeenCalled()
  })
})
