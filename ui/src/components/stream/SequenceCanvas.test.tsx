// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import type { SolSegment, SolSequenceExample } from '../../api/client'
import { buildTagColors } from '../sol-colors'
import { SequenceCanvas, type SequenceCanvasHandle, type SequenceCanvasProps } from './SequenceCanvas'
import { BAR_H, BAR_TOP, CHIP_GAP, CHIP_METRICS, CHIP_TOP, CHIP_W, CONTEXT, HEADER_W, ROW_H, layoutSequences } from './sequenceLayout'
import { EXAMPLE_EXTRAS, recordCanvasText, withWholePiece, recordedOf } from '../sol-editor/testFixtures'

const seg = (kind: SolSegment['kind'], label: string | null, element: number | null, from: number, to: number,
  originalMs = 0, replayedMs = 0): SolSegment => ({
  kind, label, element, from, to, count: to - from, firstTs: null, lastTs: null, originalMs, replayedMs,
})

const example = (entityId: string): SolSequenceExample => withWholePiece({
  entityId, events: ['home', 'search_page', 'a', 'b', 'c', 'checkout'], tags: {}, matched: true, truncated: false,
  segments: [seg('prefix', null, null, 0, 1), seg('tag', 'search_page', 0, 1, 2), seg('gap', null, 1, 2, 5, 2000, 0),
    seg('tag', 'checkout', 2, 5, 6)],
  timestamps: [], originalTotalMs: 0, replayedTotalMs: 0, ...EXAMPLE_EXTRAS,
})

const tagColors = buildTagColors(['search_page', 'checkout'])

beforeEach(() => {
  vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() {} })
  vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockReturnValue(
    { x: 0, y: 0, left: 0, top: 0, width: 1000, height: 400, right: 1000, bottom: 400, toJSON: () => ({}) } as DOMRect)
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

function setup(over: Partial<SequenceCanvasProps> = {}) {
  const onSelect = vi.fn()
  const onMenu = vi.fn()
  const props: SequenceCanvasProps = {
    examples: [example('12363')], tagColors, folded: new Set(), dimmed: false, selected: null,
    onSelect, onMenu, emptyText: 'No sequences matched', ...over,
  }
  const view = render(<SequenceCanvas {...props} />)
  return { onSelect, onMenu, view }
}

const list = () => screen.getByRole('list', { name: 'Sequence elements' })
const items = () => within(list()).getAllByRole('button')

describe('SequenceCanvas', () => {
  it('mirrors every element of the visible rows in a visually hidden list', () => {
    setup()
    expect(list().classList.contains('sv-visually-hidden')).toBe(true)
    const labels = items().map(b => b.getAttribute('aria-label') ?? b.textContent)
    expect(labels).toHaveLength(1 + 4 + 6)
    expect(labels[0]).toBe('entity 12363')
    expect(labels).toContain('search_page, step 2 of 6, entity 12363')
    // compactDuration prints `2s` / `0s`.
    expect(labels).toContain('gap, 3 events, 2s → 0s')
  })

  it('moves focus with the arrows and opens the menu on Enter and Shift+F10', () => {
    const { onMenu } = setup()
    const [header, second] = items()
    header.focus()
    fireEvent.keyDown(header, { key: 'ArrowRight' })
    expect(document.activeElement?.getAttribute('aria-label')).toBe(second.getAttribute('aria-label'))
    fireEvent.keyDown(document.activeElement!, { key: 'Enter' })
    expect(onMenu).toHaveBeenLastCalledWith({ kind: 'bar', row: 0, segment: 0 }, expect.anything())
    fireEvent.keyDown(document.activeElement!, { key: 'ArrowRight' })
    fireEvent.keyDown(document.activeElement!, { key: 'F10', shiftKey: true })
    expect(onMenu).toHaveBeenLastCalledWith({ kind: 'chip', row: 0, segment: 0, index: 0 }, expect.anything())
    fireEvent.keyDown(document.activeElement!, { key: 'ContextMenu' })
    expect(onMenu).toHaveBeenCalledTimes(3)
  })

  it('opens the menu on a right-click over a chip and selects on click', () => {
    const { onMenu, onSelect } = setup()
    const canvas = screen.getByTestId('sequence-canvas')
    const x = HEADER_W + 1 * (CHIP_W + CHIP_GAP) + CHIP_W / 2
    const y = CHIP_TOP + 5
    const ev = new MouseEvent('contextmenu', { bubbles: true, cancelable: true, clientX: x, clientY: y })
    canvas.dispatchEvent(ev)
    expect(ev.defaultPrevented).toBe(true)
    expect(onMenu).toHaveBeenCalledWith({ kind: 'chip', row: 0, segment: 1, index: 1 }, expect.anything())
    fireEvent.click(canvas, { clientX: x, clientY: y })
    expect(onSelect).toHaveBeenLastCalledWith({ kind: 'chip', row: 0, segment: 1, index: 1 })
    fireEvent.click(canvas, { clientX: 900, clientY: 300 })
    expect(onSelect).toHaveBeenLastCalledWith(null)
  })

  it('renders only the rows in view and scrolls a row into view when focus moves to it', () => {
    const examples = Array.from({ length: 200 }, (_, i) => example(`e${i}`))
    setup({ examples })
    const rowsInList = () => new Set(items().map(b => b.dataset.row)).size
    expect(rowsInList()).toBeLessThanOrEqual(Math.ceil(400 / ROW_H) + 2)
    const last = items().at(-1)!
    const lastRow = Number(last.dataset.row)
    last.focus()
    const scroller = screen.getByTestId('sequence-scroll')
    const before = scroller.scrollTop
    fireEvent.keyDown(last, { key: 'ArrowDown' })
    expect(scroller.scrollTop).toBeGreaterThan(before)
    expect((document.activeElement as HTMLElement).dataset.row).toBe(String(lastRow + 1))
    expect(rowsInList()).toBeLessThanOrEqual(Math.ceil(400 / ROW_H) + 2)
  })

  it('shows the empty text without examples and marks a dimmed canvas', () => {
    const { view } = setup({ examples: [] })
    expect(screen.getByText('No sequences matched')).toBeTruthy()
    view.rerender(<SequenceCanvas examples={[example('1')]} tagColors={tagColors} folded={new Set()} dimmed
      selected={null} onSelect={() => {}} onMenu={() => {}} emptyText="x" />)
    expect(screen.getByTestId('sequence-root').dataset.dimmed).toBe('true')
  })

  it('recordedViewListsRemovedEvents', () => {
    const ex: SolSequenceExample = {
      ...example('e1'), events: ['home', 'view', 'buy'], segments: [seg('prefix', null, null, 0, 3)],
      recorded: recordedOf(['home', 'click', 'view', 'buy']), sources: [0, 2, 3],
    }
    setup({ examples: [ex], view: 'recorded' })
    const labels = items().map(b => b.getAttribute('aria-label'))
    expect(labels).toContain('click, step 2 of 4, entity e1, removed by the query')
  })

  it('rowsPropShowsOnlyThoseRows', () => {
    const { onSelect } = setup({ examples: [example('e1'), example('e2')], rows: [1] })
    const labels = items().map(b => b.getAttribute('aria-label'))
    expect(labels[0]).toBe('entity e2')
    expect(labels.every(l => !l?.includes('e1'))).toBe(true)
    fireEvent.click(items()[0])
    // `row` is the laid row index: example 1 is laid as row 0
    expect(onSelect).toHaveBeenCalledWith({ kind: 'row', row: 0 })
  })

  it('barcodeDensityKeepsKeyboardNavigation', () => {
    setup({ density: 'barcode' })
    const [header, second] = items()
    header.focus()
    fireEvent.keyDown(header, { key: 'ArrowRight' })
    expect(document.activeElement?.getAttribute('aria-label')).toBe(second.getAttribute('aria-label'))
    expect(second.getAttribute('aria-label')).toBe('prefix, 1 events, 0s → 0s')
  })

  it('highlightIsExposed', () => {
    setup({ highlight: 1 })
    expect(screen.getByTestId('sequence-root').dataset.highlight).toBe('1')
  })

  it('omitsDataHighlightWithoutOne', () => {
    setup({ highlight: null })
    expect(screen.getByTestId('sequence-root').dataset.highlight).toBeUndefined()
  })

  it('calls onReachEnd once per approach to the bottom, and again when new rows arrive', () => {
    const examples = Array.from({ length: 50 }, (_, i) => example(`e${i}`))
    const onReachEnd = vi.fn()
    const { view } = setup({ examples, onReachEnd })
    const scroller = screen.getByTestId('sequence-scroll')
    expect(scroller.dataset.scrollRestorationId).toBe('sol-preview-rows')
    const scrollTo = (top: number) => { scroller.scrollTop = top; fireEvent.scroll(scroller) }
    // 50 rows × ROW_H, viewport 400: "near" = within one viewport height of the bottom
    const height = 50 * ROW_H
    scrollTo(height - 400 - 401)
    expect(onReachEnd).not.toHaveBeenCalled()
    scrollTo(height - 400 - 399)
    expect(onReachEnd).toHaveBeenCalledTimes(1)
    expect(onReachEnd).toHaveBeenLastCalledWith('scroll')
    scrollTo(height - 400)
    scrollTo(height - 400 - 10)
    expect(onReachEnd).toHaveBeenCalledTimes(1)
    scrollTo(0)
    scrollTo(height - 400)
    expect(onReachEnd).toHaveBeenCalledTimes(2)
    // new rows while still near the end: once more
    const more = [...examples, example('e50')]
    view.rerender(<SequenceCanvas examples={more} tagColors={tagColors} folded={new Set()} dimmed={false}
      selected={null} onSelect={() => {}} onMenu={() => {}} emptyText="x" onReachEnd={onReachEnd} />)
    expect(onReachEnd).toHaveBeenCalledTimes(3)
    expect(onReachEnd).toHaveBeenLastCalledWith('auto')
    // a user scroll after an automatic call fires once more, as a scroll
    scrollTo(height - 400 + ROW_H - 1)
    expect(onReachEnd).toHaveBeenCalledTimes(4)
    expect(onReachEnd).toHaveBeenLastCalledWith('scroll')
    scrollTo(height - 400 + ROW_H - 2)
    expect(onReachEnd).toHaveBeenCalledTimes(4)
  })

  it('a short list fires onReachEnd at once as automatic', () => {
    const onReachEnd = vi.fn()
    setup({ examples: [example('e1')], onReachEnd })
    expect(onReachEnd).toHaveBeenCalledTimes(1)
    expect(onReachEnd).toHaveBeenLastCalledWith('auto')
  })

  it('restores a scroll offset through its handle and reports scrolling', () => {
    const examples = Array.from({ length: 50 }, (_, i) => example(`e${i}`))
    const handle: { current: SequenceCanvasHandle | null } = { current: null }
    const onScrollTop = vi.fn()
    setup({ examples, handleRef: handle, onScrollTop })
    act(() => handle.current!.restoreScroll(300))
    const scroller = screen.getByTestId('sequence-scroll')
    expect(scroller.scrollTop).toBe(300)
    expect(screen.getByTestId('sequence-canvas').dataset.firstRow).toBe(String(Math.floor(300 / ROW_H)))
    scroller.scrollTop = 120
    fireEvent.scroll(scroller)
    expect(onScrollTop).toHaveBeenLastCalledWith(120)
  })

  /** Three pieces over `example`'s six events, two matches (split_count 2) and the tail. */
  const split = (entityId: string, fields: Record<string, unknown> = { split_count: 2 }): SolSequenceExample => ({
    ...example(entityId), fields,
    pieces: [{ from: 0, to: 2, fields: { split_index: 0 } }, { from: 2, to: 6, fields: { split_index: 1 } },
      { from: 6, to: 6, fields: { split_index: 2 } }],
  })

  describe('headerRowNamesTheColumns', () => {
    // visual only (no grid around it for row/columnheader roles): the hidden list's row labels carry the fields
    const cells = () => [...screen.getByTestId('seq-header').querySelectorAll('.sq-hcell')].map(c => c.textContent)

    it('names the entity, the split_count field and the sequence in dividers mode', () => {
      setup({ examples: [split('e1')], split: 'dividers' })
      const header = screen.getByTestId('seq-header')
      expect(header.getAttribute('aria-hidden')).toBe('true')
      expect(header.querySelectorAll('[role]')).toHaveLength(0)
      expect(header.getAttribute('role')).toBeNull()
      expect(cells()).toEqual(['Entity', 'split_count', 'Sequence'])
    })

    it('shows four fields and a +N header titled with the rest', () => {
      const fields = { a: 1, b: 2, c: 3, d: 4, e: 5, f: 6 }
      setup({ examples: [{ ...example('e1'), fields }] })
      expect(cells()).toEqual(['Entity', 'a', 'b', 'c', 'd', '+2', 'Sequence'])
      expect(within(screen.getByTestId('seq-header')).getByText('+2').getAttribute('title')).toBe('e, f')
    })
  })

  it('rowsModeLabelsPieces', () => {
    setup({ examples: [split('e1')], split: 'rows' })
    const labels = items().map(b => b.getAttribute('aria-label'))
    expect(labels).toContain('entity e1, piece 2 of 3, split_index 1, split_count 2')
  })

  it.each(['bars', 'markers'] as const)('marksDoNotMoveHitAreas (%s)', marks => {
    const { onMenu } = setup({ marks })
    const canvas = screen.getByTestId('sequence-canvas')
    const ev = new MouseEvent('contextmenu', {
      bubbles: true, cancelable: true, clientX: HEADER_W + CHIP_W / 2, clientY: BAR_TOP + BAR_H / 2,
    })
    canvas.dispatchEvent(ev)
    expect(onMenu).toHaveBeenCalledWith({ kind: 'bar', row: 0, segment: 0 }, expect.anything())
  })

  it.each([['markers', '1'], ['bars', '0']] as const)('markersCountTabs (%s)', (marks, tabs) => {
    const cov: SolSequenceExample = withWholePiece({
      ...example('e1'), events: ['home', 'cov', 'cov', 'end'],
      segments: [seg('prefix', null, null, 0, 1), seg('tag', 'Cov', 0, 1, 2), seg('tag', 'Cov', 1, 2, 3),
        seg('suffix', null, null, 3, 4)],
    })
    setup({ examples: [cov], tagColors: buildTagColors(['Cov']), marks })
    expect(screen.getByTestId('sequence-canvas').getAttribute('data-tab-count')).toBe(tabs)
  })

  describe('step highlight', () => {
    let canvas: ReturnType<typeof recordCanvasText>
    beforeEach(() => { canvas = recordCanvasText() })
    afterEach(() => canvas.restore())
    /** The chip labels and bar labels drawn at full alpha, in order (row headers left out). */
    const lit = () => canvas.texts().filter(([t, a]) => a === 1 && t !== 'e1').map(([t]) => t)
    const all = () => canvas.texts().map(([t]) => t).filter(t => t !== 'e1')

    /** p A x B | q… A y B | r…: occurrence 0 at 1–4, occurrence 1 after `q` events, then `r` events. */
    const twice = (q: number, r: number): SolSequenceExample => {
      const qs = Array.from({ length: q }, (_, i) => `q${i}`), rs = Array.from({ length: r }, (_, i) => `r${i}`)
      const events = ['p', 'a0', 'x', 'b0', ...qs, 'a1', 'y', 'b1', ...rs]
      const o = 4 + q
      return {
        ...example('e1'), events, recorded: recordedOf(events), sources: events.map((_, i) => i),
        segments: [seg('prefix', null, null, 0, 1), seg('tag', 'A', 0, 1, 2), seg('gap', null, 1, 2, 3), seg('tag', 'B', 2, 3, 4),
          seg('suffix', null, null, 4, events.length)],
        occurrences: [
          { occurrence: 1, kind: 'tag', label: 'A', element: 0, from: o, to: o + 1 },
          { occurrence: 1, kind: 'gap', label: null, element: 1, from: o + 1, to: o + 2 },
          { occurrence: 1, kind: 'tag', label: 'B', element: 2, from: o + 2, to: o + 3 },
        ],
        pieces: [{ from: 0, to: 4, fields: {} }, { from: 4, to: o + 3, fields: {} }, { from: o + 3, to: events.length, fields: {} }],
      }
    }

    it.each([
      ['prefix', ['prefix', 'p']],
      ['suffix', ['suffix', 'r0']],
      [0, ['A', 'A', 'a0', 'a1']],
      [1, ['gap', 'gap', 'x', 'y']],
      [2, ['B', 'B', 'b0', 'b1']],
    ] as const)('%s lights only its own events, in every occurrence', (highlight, expected) => {
      setup({ examples: [twice(1, 1)], marks: 'bars', split: 'off', highlight })
      expect(screen.getByTestId('sequence-root').dataset.highlight).toBe(String(highlight))
      expect(lit()).toEqual(expected)
    })

    it('lights an element only a later occurrence has events for', () => {
      const ex = twice(1, 1)
      // occurrence 0's gap was empty: the server drops its segment
      setup({ examples: [{ ...ex, segments: ex.segments.filter(s => s.kind !== 'gap') }], marks: 'bars', split: 'off', highlight: 1 })
      expect(lit()).toEqual(['gap', 'y'])
    })

    it('keeps an unmatched sequence (no segments) lit and fades a matched one without the step', () => {
      const unmatched = withWholePiece({ ...example('e1'), events: ['u1', 'u2'], matched: false, segments: [] })
      const without = withWholePiece({
        ...example('e1'), events: ['m1', 'm2'], segments: [seg('prefix', null, null, 0, 1), seg('tag', 'A', 0, 1, 2)],
      })
      setup({ examples: [unmatched, without], marks: 'bars', highlight: 2 })
      expect(lit()).toEqual(['u1', 'u2'])
    })

    it.each([undefined, null])('draws everything at full alpha without one (%s)', highlight => {
      setup({ examples: [twice(1, 1)], marks: 'bars', split: 'off', highlight })
      expect(lit()).toEqual(all())
      expect(all().length).toBeGreaterThan(0)
    })

    it.each([
      ['off', 'suffix', ['⋯ 5 events']],
      ['rows', 'suffix', ['⋯ 5 events']],
      ['rows', 0, ['a0', 'a1']],
    ] as const)('a folded edge follows the bars it replaces (split %s, %s)', (split, highlight, expected) => {
      // rows: the 4 events between the matches fold too, and stay faded
      setup({ examples: [twice(4, 5)], split, mode: 'fold', highlight })
      if (split === 'rows') expect(all()).toContain('⋯ 4 events')
      expect(lit().filter(t => t !== 'A')).toEqual(expected)
    })

    it('lights a folded prefix and a folded gap', () => {
      const pre = ['p0', 'p1', 'p2', 'p3']
      const ex = withWholePiece({
        ...example('e1'), events: [...pre, 'a', 'x', 'b'],
        segments: [seg('prefix', null, null, 0, 4), seg('tag', 'A', 0, 4, 5), seg('gap', null, 1, 5, 6), seg('tag', 'B', 2, 6, 7)],
      })
      setup({ examples: [ex], mode: 'fold', highlight: 'prefix' })
      expect(lit()).toEqual(['⋯ 4 events'])
      cleanup()
      setup({ examples: [ex], folded: new Set([1]), highlight: 1 })
      expect(lit()).toEqual(['⋯ 1 event · 0s → 0s'])
    })

    it('keeps a removed record faded and the prefix fold lit in the Recorded view', () => {
      const ex = withWholePiece({
        ...example('e1'), events: ['p', 'a'], segments: [seg('prefix', null, null, 0, 1), seg('tag', 'A', 0, 1, 2)],
        recorded: recordedOf(['gone', 'p', 'a']), sources: [1, 2],
      })
      setup({ examples: [ex], view: 'recorded', highlight: 'prefix' })
      expect(lit()).toEqual(['p'])
      cleanup()
      const long = { ...ex, recorded: recordedOf(['gone', 'gone', 'gone', 'p', 'a']), sources: [3, 4] }
      setup({ examples: [long], view: 'recorded', mode: 'fold', highlight: 'prefix' })
      expect(lit()).toEqual(['⋯ 4 events · 3s'])
    })
  })

  describe('align scroll', () => {
    /** An example whose first tag follows `pre` prefix events. */
    const long = (entityId: string, pre: number): SolSequenceExample => {
      const events = [...Array.from({ length: pre }, (_, i) => `p${i}`), 'search_page', 'checkout']
      return withWholePiece({
        entityId, events, tags: {}, matched: true, truncated: false,
        segments: [seg('prefix', null, null, 0, pre), seg('tag', 'search_page', 0, pre, pre + 1), seg('tag', 'checkout', 1, pre + 1, pre + 2)],
        timestamps: [], originalTotalMs: 0, replayedTotalMs: 0, ...EXAMPLE_EXTRAS,
      })
    }
    /** `both`: one fold chip plus the context left of the column; `align`: three chips. */
    const target = (alignX: number, mode: SequenceCanvasProps['mode'] = 'align') => Math.max(0, alignX - HEADER_W
      - (mode === 'both' ? CHIP_METRICS.foldW + CHIP_GAP + CONTEXT * (CHIP_W + CHIP_GAP) : 3 * (CHIP_W + CHIP_GAP)))
    const alignOf = (examples: SolSequenceExample[], mode: SequenceCanvasProps['mode']) =>
      layoutSequences(examples, tagColors, new Set(), { mode }).alignX!
    const scroller = () => screen.getByTestId('sequence-scroll')

    it('scrollsToTheAlignColumnOnANewResult', () => {
      const examples = [long('a', 300), long('b', 1)]
      setup({ examples, mode: 'both' })
      expect(target(alignOf(examples, 'both'), 'both')).toBe(0)
      // the fold chip of row a and its two context chips stay in view
      setup({ examples, mode: 'align' })
      expect(target(alignOf(examples, 'align'))).toBeGreaterThan(0)
      expect(screen.getAllByTestId('sequence-scroll')[1].scrollLeft).toBe(target(alignOf(examples, 'align')))
      cleanup()
      setup({ examples: [long('a', 300), long('b', 100)], mode: 'both' })
      expect(scroller().scrollLeft).toBe(target(alignOf([long('a', 300), long('b', 100)], 'both'), 'both'))
    })

    it('scrollsToTheAlignColumnWhenTheModeChanges', () => {
      const examples = [long('a', 30), long('b', 1)]
      const { view, onSelect, onMenu } = setup({ examples, mode: 'full' })
      expect(scroller().scrollLeft).toBe(0)
      view.rerender(<SequenceCanvas examples={examples} tagColors={tagColors} folded={new Set()} dimmed={false} selected={null}
        onSelect={onSelect} onMenu={onMenu} emptyText="" mode="align" />)
      expect(scroller().scrollLeft).toBe(target(alignOf(examples, 'align')))
    })

    it('keepsTheViewportAnchoredWhenAnAppendedPageMovesTheAlignColumn', () => {
      const first = [long('a', 10)]
      const { view, onSelect, onMenu } = setup({ examples: first, mode: 'align' })
      const before = scroller().scrollLeft
      const appended = [...first, long('b', 20)]
      const d = alignOf(appended, 'align') - alignOf(first, 'align')
      expect(d).toBeGreaterThan(0)
      view.rerender(<SequenceCanvas examples={appended} tagColors={tagColors} folded={new Set()} dimmed={false} selected={null}
        onSelect={onSelect} onMenu={onMenu} emptyText="" mode="align" />)
      expect(scroller().scrollLeft).toBe(before + d)
    })

    it('aRestoredOffsetWinsOverTheInitialAlignScroll', () => {
      const many = Array.from({ length: 50 }, (_, i) => long(`e${i}`, 300))
      const handle: { current: SequenceCanvasHandle | null } = { current: null }
      const { view, onSelect, onMenu } = setup({ examples: many, mode: 'both', handleRef: handle })
      act(() => handle.current!.restoreScroll(300))
      const onScrollTop = vi.fn()
      view.rerender(<SequenceCanvas examples={many} onScrollTop={onScrollTop} tagColors={tagColors} folded={new Set()} dimmed={false} selected={null}
        onSelect={onSelect} onMenu={onMenu} emptyText="" mode="align" handleRef={handle} />)
      expect(scroller().scrollTop).toBe(300)
      expect(scroller().scrollLeft).toBe(target(alignOf(many, 'align')))
      // the browser's scroll event for that horizontal move is no vertical scroll: nothing saved over the offset
      fireEvent.scroll(scroller())
      expect(onScrollTop).not.toHaveBeenCalled()
      expect(screen.getByTestId('sequence-canvas').dataset.firstRow).toBe(String(Math.floor(300 / ROW_H)))
    })

    it('aHorizontalScrollIsNoUserScrollForTheEndOfTheRows', () => {
      const onReachEnd = vi.fn()
      setup({ examples: [long('a', 300)], mode: 'align', onReachEnd })
      expect(onReachEnd).toHaveBeenCalledTimes(1)
      expect(onReachEnd).toHaveBeenLastCalledWith('auto')
      scroller().scrollLeft += 66
      fireEvent.scroll(scroller())
      expect(onReachEnd).toHaveBeenCalledTimes(1)
    })
  })
})
