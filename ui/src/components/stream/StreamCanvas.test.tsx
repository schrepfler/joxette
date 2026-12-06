// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { StreamCanvas, type CanvasLane } from './StreamCanvas'
import type { StreamEvent } from '../../api/streamTimeline'

const ev = (offset: number, t: number): StreamEvent => ({
  topic: 'orders', partition: 0, offset, timestamp: new Date(t).toISOString(), recordedAt: new Date(t).toISOString(),
  key: null, messageType: null, lane: '0', colour: null, entity: null, preview: null,
})

const lanes: CanvasLane[] = [
  { key: '0', label: 'partition 0', colour: '#3182ce', mode: 'events', buckets: [], events: [ev(1, 500), ev(2, 900)], message: null },
  { key: '1', label: 'partition 1', colour: '#38a169', mode: 'density', buckets: [{ t: 0, count: 3, byColour: {} }], events: [], message: null },
]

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

function setup(live = false) {
  const onView = vi.fn()
  const onSelect = vi.fn()
  render(<StreamCanvas lanes={lanes} view={{ t0: 0, t1: 1000 }} live={live} stepSeconds={1} laneHeight={44} scrollTop={0}
    limits={{ minMs: 100, maxMs: 1e9 }} compact={false} selectedKey={null} trace={[]} isDimmed={() => false}
    colourOfValue={() => '#000000'} onView={onView} onSelect={onSelect} />)
  return { onView, onSelect, canvas: screen.getByTestId('stream-canvas') }
}

describe('StreamCanvas interactions (index.html 1820-1876)', () => {
  it('exposes the view and modes for tests', () => {
    const { canvas } = setup()
    expect(canvas.dataset.viewFrom).toBe('0')
    expect(canvas.dataset.viewTo).toBe('1000')
    expect(canvas.dataset.mode).toBe('mixed')
    expect(canvas.dataset.laneHeight).toBe('44')
  })
  it('zooms around the cursor on wheel', () => {
    const { onView, canvas } = setup()
    fireEvent.wheel(canvas, { deltaY: -500, clientX: 250, clientY: 100 })
    const [v, how] = onView.mock.calls[0]
    expect(v.t1 - v.t0).toBeLessThan(1000)
    expect(v.t0 + (250 / 1000) * (v.t1 - v.t0)).toBeCloseTo(250)
    expect(how).toEqual({ remember: false, unpin: false })
  })
  it('pans on drag', () => {
    const { onView, canvas } = setup()
    fireEvent.pointerDown(canvas, { clientX: 500, clientY: 100, button: 0, pointerId: 1 })
    fireEvent.pointerMove(canvas, { clientX: 400, clientY: 100, pointerId: 1 })
    fireEvent.pointerUp(canvas, { clientX: 400, clientY: 100, pointerId: 1 })
    expect(onView).toHaveBeenLastCalledWith({ t0: 100, t1: 1100 }, { remember: false, unpin: true })
  })
  it('unpins a live view on drag and keeps its span', () => {
    const { onView, canvas } = setup(true)
    fireEvent.pointerDown(canvas, { clientX: 500, clientY: 100, button: 0, pointerId: 1 })
    fireEvent.pointerMove(canvas, { clientX: 400, clientY: 100, pointerId: 1 })
    const [v, how] = onView.mock.calls.at(-1)!
    expect(v.t1 - v.t0).toBeCloseTo(1000)
    expect(how.unpin).toBe(true)
  })
  it('zooms to a shift-dragged range and remembers the old view for Back', () => {
    const { onView, canvas } = setup()
    fireEvent.pointerDown(canvas, { clientX: 200, clientY: 100, button: 0, shiftKey: true, pointerId: 1 })
    fireEvent.pointerMove(canvas, { clientX: 600, clientY: 100, pointerId: 1 })
    fireEvent.pointerUp(canvas, { clientX: 600, clientY: 100, pointerId: 1 })
    expect(onView).toHaveBeenLastCalledWith({ t0: 200, t1: 600 }, { remember: true, unpin: true })
  })
  it('selects the event under a click in an events lane', () => {
    const { onSelect, canvas } = setup()
    const y = 28 + 22   // AXIS_H + half the first lane
    fireEvent.pointerDown(canvas, { clientX: 502, clientY: y, button: 0, pointerId: 1 })
    fireEvent.pointerUp(canvas, { clientX: 502, clientY: y, pointerId: 1 })
    expect(onSelect).toHaveBeenCalledWith(expect.objectContaining({ offset: 1 }))
    fireEvent.pointerDown(canvas, { clientX: 700, clientY: y, button: 0, pointerId: 1 })
    fireEvent.pointerUp(canvas, { clientX: 700, clientY: y, pointerId: 1 })
    expect(onSelect).toHaveBeenLastCalledWith(null)
  })
  it('keeps the right edge of a live view pinned when zooming with the wheel', () => {
    const { onView, canvas } = setup(true)
    const before = Number(canvas.dataset.viewTo)
    fireEvent.wheel(canvas, { deltaY: 300, clientX: 100, clientY: 100 })
    const [v, how] = onView.mock.calls.at(-1)!
    expect(v.t1 - v.t0).toBeGreaterThan(1000)
    expect(how).toEqual({ remember: false, unpin: false })
    expect(v.t1).toBeGreaterThanOrEqual(before)          // the live edge, not the anchor under the cursor
    expect(v.t1).toBeGreaterThan(Date.now() - 60_000)
  })
  it('does not unpin a live view on a click without a drag', () => {
    const { onView, onSelect, canvas } = setup(true)
    fireEvent.pointerDown(canvas, { clientX: 500, clientY: 100, button: 0, pointerId: 1 })
    fireEvent.pointerMove(canvas, { clientX: 502, clientY: 100, pointerId: 1 })
    fireEvent.pointerUp(canvas, { clientX: 502, clientY: 100, pointerId: 1 })
    expect(onView).not.toHaveBeenCalled()
    expect(onSelect).toHaveBeenCalledTimes(1)
  })
  it('is focusable, labelled, and zooms and pans from the keyboard', () => {
    const { onView, canvas } = setup()
    expect(canvas.getAttribute('role')).toBe('img')
    expect(canvas.tabIndex).toBe(0)
    expect(canvas.getAttribute('aria-label')).toMatch(/2 lanes/)
    canvas.focus()
    expect(document.activeElement).toBe(canvas)
    fireEvent.keyDown(canvas, { key: '+' })
    expect(onView).toHaveBeenLastCalledWith({ t0: 250, t1: 750 }, { remember: false, unpin: false })
    fireEvent.keyDown(canvas, { key: 'ArrowRight', shiftKey: true })
    expect(onView).toHaveBeenLastCalledWith({ t0: 100, t1: 1100 }, { remember: false, unpin: true })
    onView.mockClear()
    fireEvent.keyDown(canvas, { key: 'ArrowRight' })      // plain arrows belong to the page's selection stepping
    expect(onView).not.toHaveBeenCalled()
  })
})

describe('StreamCanvas lifecycle', () => {
  it('disconnects observers and cancels the live frame loop on unmount', () => {
    const disconnects: string[] = []
    vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() { disconnects.push('resize') } })
    const realMO = globalThis.MutationObserver
    vi.stubGlobal('MutationObserver', class extends realMO { disconnect() { disconnects.push('mutation'); super.disconnect() } })
    const raf = vi.spyOn(window, 'requestAnimationFrame').mockImplementation(() => 42)
    const cancel = vi.spyOn(window, 'cancelAnimationFrame').mockImplementation(() => {})
    const { unmount } = render(<StreamCanvas lanes={lanes} view={{ t0: 0, t1: 1000 }} live stepSeconds={1} laneHeight={44}
      scrollTop={0} limits={{ minMs: 100, maxMs: 1e9 }} compact={false} selectedKey={null} trace={[]} isDimmed={() => false}
      colourOfValue={() => '#000000'} onView={() => {}} onSelect={() => {}} />)
    expect(raf).toHaveBeenCalled()
    unmount()
    expect(cancel).toHaveBeenCalledWith(42)
    expect(disconnects).toEqual(expect.arrayContaining(['resize', 'mutation']))
  })
  it('re-reads theme colours when the theme attribute on <html> changes', async () => {
    setup()
    const spy = vi.spyOn(window, 'getComputedStyle')
    document.documentElement.setAttribute('data-theme', 'dark')
    await waitFor(() => expect(spy).toHaveBeenCalledWith(document.documentElement))
    document.documentElement.removeAttribute('data-theme')
  })
})

