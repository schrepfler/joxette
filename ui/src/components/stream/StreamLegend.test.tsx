// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { StreamSource } from '../../api/streamTimeline'
import { DisplayValueProvider } from './matcherLabels'
import { ColourLegend, LEGEND_MAX, type ColourLegendProps } from './StreamLegend'

type DragCfg = { element: HTMLElement; getInitialData(a: unknown): Record<string, unknown> }
const dnd = vi.hoisted(() => ({ drags: [] as unknown[] }))
vi.mock('@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter', () => ({
  draggable: (cfg: unknown) => { dnd.drags.push(cfg); return () => { dnd.drags.splice(dnd.drags.indexOf(cfg), 1) } },
}))

const entries = (n: number) => Array.from({ length: n }, (_, i) => ({ value: `v${String(i).padStart(2, '0')}`, count: 100 - i }))

function renderLegend(extra: Partial<ColourLegendProps> = {}): ColourLegendProps {
  const props: ColourLegendProps = {
    dimension: 'messageType', entries: entries(3), filters: [], current: null, onHighlight: vi.fn(), onToggleDim: vi.fn(), ...extra,
  }
  render(<ColourLegend {...props} />)
  return props
}

afterEach(() => { cleanup(); dnd.drags.length = 0 })

describe('ColourLegend with matcher labels', () => {
  const display = (d: string, v: string) => (d === 'matcher:fixture' && v !== '(none)' ? (v === '12' ? 'marketSet' : `#?${v}`) : v)

  it('shows each id by its label, keeps the id in the highlight and the pin, and filters by label', () => {
    const onHighlight = vi.fn()
    const onToggleDim = vi.fn()
    render(
      <DisplayValueProvider display={display}>
        <ColourLegend dimension="matcher:fixture" entries={[{ value: '12', count: 5 }, { value: '99', count: 3 }, { value: '(none)', count: 1 }]}
          filters={[]} current={null} onHighlight={onHighlight} onToggleDim={onToggleDim} />
      </DisplayValueProvider>)
    expect(screen.getAllByTestId('stream-legend-entry').map(b => b.querySelector('.v')!.textContent)).toEqual(['marketSet', '#?99', '(none)'])
    fireEvent.pointerEnter(screen.getAllByTestId('stream-legend-entry')[0])
    fireEvent.click(screen.getAllByTestId('stream-legend-entry')[0])
    expect(onHighlight).toHaveBeenCalledWith('12')
    expect(onToggleDim).toHaveBeenCalledWith('12')
  })
})

describe('ColourLegend', () => {
  it('is a group of entry buttons labelled by the dimension, sorted as given, without the count in their names', () => {
    renderLegend()
    const group = screen.getByRole('group', { name: 'Colour legend: messageType' })
    expect(group).toBeTruthy()
    expect(screen.getAllByTestId('stream-legend-entry').map(b => b.textContent)).toEqual(['v00100', 'v0199', 'v0298'])
    // Not a <button>: Firefox does not start a native drag from one.
    expect(screen.getByRole('button', { name: 'v01' }).tagName).toBe('SPAN')
  })

  it('highlights an entry on hover and on focus, and clears it on leave and blur', () => {
    const p = renderLegend()
    const v01 = screen.getByRole('button', { name: 'v01' })
    fireEvent.pointerEnter(v01)
    fireEvent.pointerLeave(v01)
    fireEvent.focus(v01)
    fireEvent.blur(v01)
    expect((p.onHighlight as ReturnType<typeof vi.fn>).mock.calls.map(c => c[0])).toEqual(['v01', null, 'v01', null])
  })

  it('tracks hover and focus apart: the highlight is the hovered entry, else the focused one', () => {
    const p = renderLegend()
    fireEvent.focus(screen.getByRole('button', { name: 'v00' }))
    fireEvent.pointerEnter(screen.getByRole('button', { name: 'v01' }))
    fireEvent.pointerLeave(screen.getByRole('button', { name: 'v01' }))
    fireEvent.blur(screen.getByRole('button', { name: 'v00' }))
    expect((p.onHighlight as ReturnType<typeof vi.fn>).mock.calls.map(c => c[0])).toEqual(['v00', 'v01', 'v00', null])
  })

  it('drops the highlight of an entry the filter removes, though it got no pointer leave', () => {
    const p = renderLegend({ entries: [...entries(14), { value: 'OrderPaid', count: 1 }] })
    fireEvent.click(screen.getByTestId('stream-legend-more'))
    fireEvent.pointerEnter(screen.getByRole('button', { name: 'v13' }))
    fireEvent.change(screen.getByRole('textbox', { name: 'Filter colour values' }), { target: { value: 'orderp' } })
    expect((p.onHighlight as ReturnType<typeof vi.fn>).mock.calls.map(c => c[0])).toEqual(['v13', null])
  })

  it('drops the highlight of a value that leaves the view, and does not restore it when the value returns', () => {
    const onHighlight = vi.fn()
    const props = { dimension: 'messageType' as const, filters: [], current: null, onHighlight, onToggleDim: vi.fn() }
    const { rerender } = render(<ColourLegend {...props} entries={entries(3)} />)
    fireEvent.focus(screen.getByRole('button', { name: 'v01' }))
    rerender(<ColourLegend {...props} entries={entries(1)} />)
    rerender(<ColourLegend {...props} entries={entries(3)} />)
    expect(onHighlight.mock.calls.map(c => c[0])).toEqual(['v01', null])
  })

  it('clears its highlight when it unmounts', () => {
    const onHighlight = vi.fn()
    const { unmount } = render(<ColourLegend dimension="messageType" entries={entries(3)} filters={[]} current={null}
      onHighlight={onHighlight} onToggleDim={vi.fn()} />)
    fireEvent.pointerEnter(screen.getByRole('button', { name: 'v01' }))
    unmount()
    expect(onHighlight.mock.calls.map(c => c[0])).toEqual(['v01', null])
  })

  it('keeps the live count out of the entry title (it is shown beside the value)', () => {
    renderLegend()
    expect(screen.getByRole('button', { name: 'v00' }).title).toBe('Click to pin a highlight.')
  })

  it('renders no title on an entry with nothing to say', () => {
    renderLegend({ onToggleDim: undefined })
    expect(screen.getByRole('button', { name: 'v00' }).hasAttribute('title')).toBe(false)
  })

  it('marks the entry of the event under the canvas pointer', () => {
    renderLegend({ current: 'v01' })
    expect(screen.getByRole('button', { name: 'v01' }).getAttribute('aria-current')).toBe('true')
    expect(screen.getByRole('button', { name: 'v00' }).getAttribute('aria-current')).toBeNull()
  })

  it('a click toggles the entry\'s dim chip, and an entry with one is pressed', () => {
    const p = renderLegend({ filters: [{ mode: 'dim', key: 'messageType', value: 'v01' }, { mode: 'dim', key: 'topic', value: 'v02' }] })
    expect(screen.getByRole('button', { name: 'v01' }).getAttribute('aria-pressed')).toBe('true')
    expect(screen.getByRole('button', { name: 'v02' }).getAttribute('aria-pressed')).toBe('false')
    fireEvent.click(screen.getByRole('button', { name: 'v00' }))
    expect(p.onToggleDim).toHaveBeenCalledWith('v00')
  })

  it('shows 12 entries, then "+N more" expands the full list with a case-insensitive filter', () => {
    renderLegend({ entries: [...entries(14), { value: 'OrderPaid', count: 1 }] })
    expect(screen.getAllByTestId('stream-legend-entry')).toHaveLength(LEGEND_MAX)
    const more = screen.getByTestId('stream-legend-more')
    expect(more.textContent).toBe('+3 more')
    fireEvent.click(more)
    expect(screen.getAllByTestId('stream-legend-entry')).toHaveLength(15)
    expect(screen.getByTestId('stream-legend').dataset.expanded).toBe('true')
    const filter = screen.getByRole('textbox', { name: 'Filter colour values' })
    fireEvent.change(filter, { target: { value: 'orderp' } })
    expect(screen.getAllByTestId('stream-legend-entry').map(b => b.textContent)).toEqual(['OrderPaid1'])
    fireEvent.change(filter, { target: { value: 'zzz' } })
    expect(screen.queryAllByTestId('stream-legend-entry')).toHaveLength(0)
    expect(screen.getByText('No values match')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: 'Show fewer' }))
    expect(screen.getAllByTestId('stream-legend-entry')).toHaveLength(LEGEND_MAX)
    expect(screen.queryByRole('textbox', { name: 'Filter colour values' })).toBeNull()
  })

  it('keeps the (none) entry\'s dashed swatch and title', () => {
    renderLegend({ entries: [{ value: '(none)', count: 2 }, { value: 'PAID', count: 1 }] })
    const none = screen.getByRole('button', { name: '(none)' })
    const swatch = none.querySelector<HTMLElement>('.sv-swatch')!
    expect(swatch.dataset.none).toBe('true')
    expect(swatch.style.borderStyle).toBe('dashed')
    expect(none.title).toContain('No value: drawn in the lane colour.')
    expect(screen.getByRole('button', { name: 'PAID' }).querySelector<HTMLElement>('.sv-swatch')!.style.background).toContain('--chart-cat')
  })

  it('on /timeline every entry drags as stream-legend-group data (a non-button element)', () => {
    const source: StreamSource = { kind: 'topics', topics: ['orders'] }
    renderLegend({ drag: { panel: 1, source, lanesBy: 'topic' } })
    const v01 = screen.getByRole('button', { name: 'v01' })
    const cfg = (dnd.drags as DragCfg[]).find(c => c.element === v01)!
    expect(cfg.getInitialData({ input: {} })).toEqual({
      type: 'stream-legend-group', panel: 1, source, lanesBy: 'topic', dimension: 'messageType', value: 'v01',
    })
    expect(v01.title).toContain('Drag out')
    expect(v01.tagName).not.toBe('BUTTON')
    expect(screen.getAllByTestId('stream-legend-entry')).toHaveLength(dnd.drags.length)
  })

  it('on /timeline the context menu adds a panel (keyboard: context-menu key, Shift+F10), and drag stays registered', () => {
    const source: StreamSource = { kind: 'topics', topics: ['orders'] }
    const onOpenInNewTimeline = vi.fn()
    renderLegend({ drag: { panel: 0, source, lanesBy: 'topic' }, onOpenInNewTimeline })
    const v01 = screen.getByRole('button', { name: 'v01' })
    expect(dnd.drags).toHaveLength(3)
    fireEvent.keyDown(v01, { key: 'ContextMenu' })
    fireEvent.click(screen.getByRole('menuitem', { name: 'Open in a new timeline' }))
    expect(onOpenInNewTimeline).toHaveBeenCalledWith('v01')
    expect(screen.queryByRole('menu')).toBeNull()
    fireEvent.keyDown(screen.getByRole('button', { name: 'v02' }), { key: 'F10', shiftKey: true })
    expect(screen.getByRole('menu', { name: 'Actions for v02' })).toBeTruthy()
    fireEvent.keyDown(screen.getByRole('menuitem'), { key: 'Escape' })
    expect(screen.queryByRole('menu')).toBeNull()
  })

  it('on /timeline at the panel limit the menu item is disabled with a reason and does nothing', () => {
    const source: StreamSource = { kind: 'topics', topics: ['orders'] }
    const onOpenInNewTimeline = vi.fn()
    renderLegend({ drag: { panel: 0, source, lanesBy: 'topic' }, onOpenInNewTimeline, openDisabledReason: 'At most 6 timelines' })
    fireEvent.contextMenu(screen.getByRole('button', { name: 'v01' }))
    const item = screen.getByRole('menuitem', { name: 'Open in a new timeline' })
    expect(item.getAttribute('aria-disabled')).toBe('true')
    expect(item.title).toBe('At most 6 timelines')
    fireEvent.click(item)
    expect(onOpenInNewTimeline).not.toHaveBeenCalled()
  })

  it('the menu opens next to its entry, in the legend\'s coordinates, kept inside the legend', () => {
    const rect = (l: number, t: number, w: number, h: number) =>
      ({ left: l, top: t, width: w, height: h, right: l + w, bottom: t + h, x: l, y: t, toJSON: () => ({}) }) as DOMRect
    const spy = vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockImplementation(function (this: HTMLElement) {
      if (this.dataset.testid === 'stream-legend') return rect(100, 50, 400, 40)
      if (this.textContent?.startsWith('v02')) return rect(450, 60, 60, 22)
      return rect(0, 0, 0, 0)
    })
    const w = vi.spyOn(HTMLElement.prototype, 'offsetWidth', 'get').mockReturnValue(150)
    try {
      renderLegend({ onOpenInNewTimeline: vi.fn() })
      fireEvent.contextMenu(screen.getByRole('button', { name: 'v02' }))
      const menu = screen.getByRole('menu')
      // Entry at x=450 (legend x=350) would overflow the 400px legend by 100px: clamped to 400-150.
      expect(menu.style.left).toBe('250px')
      expect(menu.style.top).toBe('34px') // entry bottom 82 - legend top 50 + 2
    } finally { spy.mockRestore(); w.mockRestore() }
  })

  it('on a single-source page the context action opens the group in a new timeline; Escape closes it', () => {
    const onOpenInNewTimeline = vi.fn()
    renderLegend({ onOpenInNewTimeline })
    expect(dnd.drags).toHaveLength(0)
    const v01 = screen.getByRole('button', { name: 'v01' })
    expect(v01.title).toContain('Right-click to open it in a new timeline')
    fireEvent.contextMenu(v01)
    fireEvent.keyDown(screen.getByRole('menuitem', { name: 'Open in a new timeline' }), { key: 'Escape' })
    expect(screen.queryByRole('menu')).toBeNull()
    fireEvent.contextMenu(v01)
    fireEvent.click(screen.getByRole('menuitem', { name: 'Open in a new timeline' }))
    expect(onOpenInNewTimeline).toHaveBeenCalledWith('v01')
    expect(screen.queryByRole('menu')).toBeNull()
  })

  it('the context menu closes when focus leaves it, and when its entry leaves the list', () => {
    const props: ColourLegendProps = {
      dimension: 'messageType', entries: entries(3), filters: [], current: null, onHighlight: vi.fn(), onToggleDim: vi.fn(),
      onOpenInNewTimeline: vi.fn(),
    }
    const { rerender } = render(<ColourLegend {...props} />)
    fireEvent.contextMenu(screen.getByRole('button', { name: 'v01' }))
    const item = screen.getByRole('menuitem', { name: 'Open in a new timeline' })
    fireEvent.blur(item, { relatedTarget: screen.getByRole('menu') })
    expect(screen.queryByRole('menu')).not.toBeNull()
    fireEvent.blur(item, { relatedTarget: screen.getByRole('button', { name: 'v00' }) })
    expect(screen.queryByRole('menu')).toBeNull()
    fireEvent.contextMenu(screen.getByRole('button', { name: 'v01' }))
    expect(screen.queryByRole('menu')).not.toBeNull()
    rerender(<ColourLegend {...props} entries={entries(3).filter(e => e.value !== 'v01')} />)
    expect(screen.queryByRole('menu')).toBeNull()
    rerender(<ColourLegend {...props} />)
    expect(screen.queryByRole('menu')).toBeNull()
  })
})
