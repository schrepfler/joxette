// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { StreamLanes, type GutterLane } from './StreamLanes'

const lane = (key: string, extra: Partial<GutterLane> = {}): GutterLane => ({
  key, label: key, colour: '#3182ce', total: 120, spanMs: 60_000, pinned: false, status: null, error: false,
  isOther: false, otherValues: 0, ...extra,
})

afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
})

function setup(lanes: GutterLane[]) {
  const handlers = { onScroll: vi.fn(), onColour: vi.fn(), onPin: vi.fn(), onHide: vi.fn(), onReorder: vi.fn(), onRetry: vi.fn() }
  render(<StreamLanes lanes={lanes} laneHeight={44} scrollTop={0} palette={['#111111', '#222222']} {...handlers} />)
  return handlers
}

describe('StreamLanes (index.html 2299-2330, 2383-2438)', () => {
  it('renders a row per lane with label, rate, count and status', () => {
    setup([lane('orders', { status: 'paused' }), lane('other', { isOther: true, otherValues: 7 })])
    const row = screen.getByTestId('stream-lane-orders')
    expect(row.textContent).toContain('orders')
    expect(row.textContent).toContain('2.0/s · 120')
    expect(row.textContent).toContain('not recording')
    expect(screen.getByTestId('stream-lane-other').textContent).toContain('other (7 values)')
    expect(screen.queryByLabelText('Pin other')).toBeNull()
  })
  it('pins, hides and retries', () => {
    const h = setup([lane('a', { error: true })])
    fireEvent.click(screen.getByLabelText('Pin a'))
    fireEvent.click(screen.getByLabelText('Hide a'))
    fireEvent.click(screen.getByText('Retry'))
    expect(h.onPin).toHaveBeenCalledWith('a')
    expect(h.onHide).toHaveBeenCalledWith('a')
    expect(h.onRetry).toHaveBeenCalled()
  })
  it('picks a colour from the menu and closes it on Escape', () => {
    const h = setup([lane('a')])
    fireEvent.click(screen.getByLabelText('Choose a colour for a'))
    fireEvent.click(screen.getByLabelText('Colour 2'))
    expect(h.onColour).toHaveBeenCalledWith('a', '#222222')
    expect(screen.queryByRole('dialog')).toBeNull()
    fireEvent.click(screen.getByLabelText('Choose a colour for a'))
    fireEvent.keyDown(document, { key: 'Escape' })
    expect(screen.queryByRole('dialog')).toBeNull()
  })
  it('reorders a lane by dragging it above another', () => {
    const h = setup([lane('a'), lane('b')])
    vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockImplementation(function (this: HTMLElement) {
      const top = this.dataset.lane === 'a' ? 0 : this.dataset.lane === 'b' ? 44 : 0
      return { x: 0, y: top, left: 0, top, width: 264, height: 44, right: 264, bottom: top + 44, toJSON: () => ({}) } as DOMRect
    })
    fireEvent.pointerDown(screen.getByTestId('stream-lane-b'), { clientY: 60, button: 0 })
    fireEvent.pointerMove(window, { clientY: 10 })
    fireEvent.pointerUp(window, { clientY: 10 })
    expect(h.onReorder).toHaveBeenCalledWith('b', 'a')
  })
})
