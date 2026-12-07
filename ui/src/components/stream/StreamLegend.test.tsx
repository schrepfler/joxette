// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { ColourLegend, LEGEND_MAX, type ColourLegendProps } from './StreamLegend'

const entries = (n: number) => Array.from({ length: n }, (_, i) => ({ value: `v${String(i).padStart(2, '0')}`, count: 100 - i }))

function renderLegend(extra: Partial<ColourLegendProps> = {}): ColourLegendProps {
  const props: ColourLegendProps = {
    dimension: 'messageType', entries: entries(3), filters: [], current: null, onHighlight: vi.fn(), onToggleDim: vi.fn(), ...extra,
  }
  render(<ColourLegend {...props} />)
  return props
}

afterEach(cleanup)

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
})
