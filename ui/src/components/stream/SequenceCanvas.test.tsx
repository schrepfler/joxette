// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import type { SolSegment, SolSequenceExample } from '../../api/client'
import { buildTagColors } from '../sol-colors'
import { SequenceCanvas, type SequenceCanvasProps } from './SequenceCanvas'
import { CHIP_GAP, CHIP_TOP, CHIP_W, HEADER_W, ROW_H } from './sequenceLayout'
import { EXAMPLE_EXTRAS, recordedOf } from '../sol-editor/testFixtures'

const seg = (kind: SolSegment['kind'], label: string | null, element: number | null, from: number, to: number,
  originalMs = 0, replayedMs = 0): SolSegment => ({
  kind, label, element, from, to, count: to - from, firstTs: null, lastTs: null, originalMs, replayedMs,
})

const example = (entityId: string): SolSequenceExample => ({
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
    expect(onSelect).toHaveBeenCalledWith({ kind: 'row', row: 1 })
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
})
