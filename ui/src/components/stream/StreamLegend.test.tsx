// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { StreamSource } from '../../api/streamTimeline'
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

describe('ColourLegend', () => {
  it('is a group of entry buttons labelled by the dimension, sorted as given, without the count in their names', () => {
    renderLegend()
    const group = screen.getByRole('group', { name: 'Colour legend: messageType' })
    expect(group).toBeTruthy()
    expect(screen.getAllByTestId('stream-legend-entry').map(b => b.textContent)).toEqual(['v00100', 'v0199', 'v0298'])
    expect(screen.getByRole('button', { name: 'v01' }).tagName).toBe('BUTTON')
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

  it('on /timeline every entry drags as stream-legend-group data, and has no context menu', () => {
    const source: StreamSource = { kind: 'topics', topics: ['orders'] }
    renderLegend({ drag: { panel: 1, source, lanesBy: 'topic' } })
    const v01 = screen.getByRole('button', { name: 'v01' })
    const cfg = (dnd.drags as DragCfg[]).find(c => c.element === v01)!
    expect(cfg.getInitialData({ input: {} })).toEqual({
      type: 'stream-legend-group', panel: 1, source, lanesBy: 'topic', dimension: 'messageType', value: 'v01',
    })
    expect(v01.title).toContain('Drag out to open it in a new timeline')
    fireEvent.contextMenu(v01)
    expect(screen.queryByRole('menu')).toBeNull()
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
