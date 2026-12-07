// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { createRef, Profiler, type MutableRefObject } from 'react'
import { StreamCanvas, type CanvasLane, type StreamCanvasProps } from './StreamCanvas'
import { streamHoverStore } from '../../stores/streamHover'
import { AXIS_H, eventKey } from './streamLayout'
import type { StreamEvent } from '../../api/streamTimeline'

const ev = (offset: number, t: number): StreamEvent => ({
  topic: 'orders', partition: 0, offset, timestamp: new Date(t).toISOString(), recordedAt: new Date(t).toISOString(),
  key: null, messageType: null, lane: '0', colour: null, entity: null, preview: null,
})

const lanes: CanvasLane[] = [
  { key: '0', label: 'partition 0', colour: '#3182ce', mode: 'events', buckets: [], events: [ev(1, 500), ev(2, 900)], message: null, messageTone: 'error' },
  { key: '1', label: 'partition 1', colour: '#38a169', mode: 'density', buckets: [{ t: 0, count: 3, byColour: {} }], events: [], message: null, messageTone: 'warn' },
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
    fireEvent.pointerDown(canvas, { clientX: 500, clientY: 50, button: 0, pointerId: 1 })
    fireEvent.pointerMove(canvas, { clientX: 502, clientY: 50, pointerId: 1 })
    fireEvent.pointerUp(canvas, { clientX: 502, clientY: 50, pointerId: 1 })
    expect(onView).not.toHaveBeenCalled()
    expect(onSelect).toHaveBeenCalledTimes(1)
  })
  it('ignores clicks on density lanes and on the axis', () => {
    const { onSelect, canvas } = setup()
    for (const y of [100, 10]) {        // lane 1 (density), then the axis
      fireEvent.pointerDown(canvas, { clientX: 500, clientY: y, button: 0, pointerId: 1 })
      fireEvent.pointerUp(canvas, { clientX: 500, clientY: y, pointerId: 1 })
    }
    expect(onSelect).not.toHaveBeenCalled()
  })
  it('zooms a live view on double-click keeping the right edge, without unpinning', () => {
    const { onView, canvas } = setup(true)
    const t1 = Number(canvas.dataset.viewTo)
    fireEvent.doubleClick(canvas, { clientX: 300, clientY: 100 })
    const [v, how] = onView.mock.calls.at(-1)!
    expect(Math.round(v.t1)).toBe(t1)
    expect(v.t1 - v.t0).toBeCloseTo(200)
    expect(how).toEqual({ remember: false, unpin: false })
  })
  it('is focusable, labelled, and zooms and pans from the keyboard', () => {
    const { onView, canvas } = setup()
    expect(canvas.getAttribute('role')).toBe('application')
    expect(canvas.getAttribute('aria-roledescription')).toBe('timeline')
    const tip = document.getElementById(canvas.getAttribute('aria-describedby')!)
    expect(tip?.getAttribute('role')).toBe('tooltip')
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

// ---- held live view and per-frame cost ---------------------------------------------------------

/** A recording 2D context per canvas, counting base-layer draws by `save()` calls. */
function mockContexts() {
  const ctxs = new Map<HTMLCanvasElement, Record<string, unknown> & { saves: number }>()
  vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockImplementation(function (this: HTMLCanvasElement) {
    let c = ctxs.get(this)
    if (!c) {
      const noop = () => {}
      c = {
        saves: 0, fillStyle: '', strokeStyle: '', lineWidth: 1, font: '', textAlign: 'left', textBaseline: 'top', globalAlpha: 1,
        fillRect: noop, clearRect: noop, beginPath: noop, rect: noop, fill: noop, stroke: noop, moveTo: noop, lineTo: noop,
        fillText: noop, restore: noop, clip: noop, setTransform: noop, arc: noop, roundRect: noop, measureText: () => ({ width: 10 }),
      }
      const rec = c
      rec.save = () => { rec.saves++ }
      ctxs.set(this, c)
    }
    return c as unknown as CanvasRenderingContext2D
  } as unknown as HTMLCanvasElement['getContext'])
  return (canvas: HTMLElement) => ctxs.get(canvas as HTMLCanvasElement)?.saves ?? 0
}

describe('StreamCanvas frame loop (index.html 3061-3083)', () => {
  const T = 1_000_000
  let frames: FrameRequestCallback[] = []
  beforeEach(() => {
    frames = []
    vi.spyOn(Date, 'now').mockReturnValue(T)
    vi.spyOn(window, 'requestAnimationFrame').mockImplementation(cb => { frames.push(cb); return frames.length })
    vi.spyOn(window, 'cancelAnimationFrame').mockImplementation(() => {})
  })
  const runFrame = () => {
    const pending = frames
    frames = []
    act(() => { for (const f of pending) f(0) })
  }
  const base = (over: Partial<React.ComponentProps<typeof StreamCanvas>> = {}): React.ComponentProps<typeof StreamCanvas> => ({
    lanes, view: { t0: T - 1000, t1: T }, live: true, stepSeconds: 1, laneHeight: 44, scrollTop: 0,
    limits: { minMs: 100, maxMs: 1e9 }, compact: false, selectedKey: null, trace: [], isDimmed: () => false,
    colourOfValue: () => '#000000', onView: vi.fn(), onSelect: vi.fn(), ...over,
  })

  it('does not redraw the base layer for a parent render with unchanged props, nor for a frame whose view did not move', () => {
    const saves = mockContexts()
    const props = base({ live: false, view: { t0: 0, t1: 1000 } })
    const { rerender } = render(<StreamCanvas {...props} />)
    const canvas = screen.getByTestId('stream-canvas')
    const n = saves(canvas)
    expect(n).toBeGreaterThan(0)
    rerender(<StreamCanvas {...props} />)
    rerender(<StreamCanvas {...props} view={{ t0: 0, t1: 1000 }} />)    // equal view, new object
    expect(saves(canvas)).toBe(n)

    cleanup()
    const live = base()
    const r = render(<StreamCanvas {...live} />)
    const c2 = screen.getByTestId('stream-canvas')
    const m = saves(c2)
    runFrame()
    runFrame()
    expect(saves(c2)).toBe(m)                          // the clock has not moved a device pixel
    ;(Date.now as unknown as ReturnType<typeof vi.fn>).mockReturnValue(T + 5)
    runFrame()
    expect(saves(c2)).toBe(m + 1)
    expect(c2.dataset.viewTo).toBe(String(T + 5))
    r.rerender(<StreamCanvas {...live} />)              // a parent render does not restart the loop
    expect(saves(c2)).toBe(m + 1)
  })

  it('holds a live view while the pointer is over it, even when the parent passes a later view', () => {
    const props = base()
    const { rerender } = render(<StreamCanvas {...props} />)
    const canvas = screen.getByTestId('stream-canvas')
    expect(canvas.dataset.viewTo).toBe(String(T))
    fireEvent.pointerEnter(canvas.parentElement!)
    ;(Date.now as unknown as ReturnType<typeof vi.fn>).mockReturnValue(T + 5000)
    rerender(<StreamCanvas {...props} view={{ t0: T + 4000, t1: T + 5000 }} />)
    runFrame()
    expect(canvas.dataset.viewFrom).toBe(String(T - 1000))
    expect(canvas.dataset.viewTo).toBe(String(T))
  })

  it('keeps the right edge on a wheel zoom while held, and resumes from now when the pointer leaves', () => {
    const props = base()
    const { rerender } = render(<StreamCanvas {...props} />)
    const canvas = screen.getByTestId('stream-canvas')
    fireEvent.pointerEnter(canvas.parentElement!)
    ;(Date.now as unknown as ReturnType<typeof vi.fn>).mockReturnValue(T + 5000)
    fireEvent.wheel(canvas, { deltaY: 400, clientX: 200, clientY: 100 })
    const [v, how] = (props.onView as ReturnType<typeof vi.fn>).mock.calls.at(-1)!
    expect(v.t1).toBe(T)
    expect(how).toEqual({ remember: false, unpin: false })
    const span = v.t1 - v.t0
    // The parent (useTimeWindow) re-anchors the new span to its own now.
    rerender(<StreamCanvas {...props} view={{ t0: T + 5000 - span, t1: T + 5000 }} />)
    expect(Number(canvas.dataset.viewTo)).toBe(T)
    expect(Number(canvas.dataset.viewTo) - Number(canvas.dataset.viewFrom)).toBeCloseTo(span, -1)
    fireEvent.pointerLeave(canvas.parentElement!)
    expect(Number(canvas.dataset.viewTo)).toBeGreaterThan(T + 5000 - span / 1000 - 1)
    expect(Number(canvas.dataset.viewTo)).toBeLessThanOrEqual(T + 5000)
  })
})

describe('StreamCanvas shared crosshair (stacked panels)', () => {
  afterEach(() => streamHoverStore.setState(() => ({ t: null, panel: null })))

  /** Overlay crosshair x positions per canvas: drawCrosshair's moveTo(x + 0.5, AXIS_H). */
  function mockCrosshairs() {
    const xs = new Map<HTMLCanvasElement, number[]>()
    vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockImplementation(function (this: HTMLCanvasElement) {
      const canvas = this
      const noop = () => {}
      return {
        fillStyle: '', strokeStyle: '', lineWidth: 1, font: '', textAlign: 'left', textBaseline: 'top', globalAlpha: 1,
        fillRect: noop, clearRect: noop, beginPath: noop, rect: noop, fill: noop, stroke: noop, lineTo: noop, save: noop,
        fillText: noop, restore: noop, clip: noop, setTransform: noop, arc: noop, roundRect: noop, measureText: () => ({ width: 10 }),
        moveTo: (x: number, y: number) => { if (y === 28) xs.set(canvas, [...(xs.get(canvas) ?? []), x]) },
      } as unknown as CanvasRenderingContext2D
    } as unknown as HTMLCanvasElement['getContext'])
    return (overlay: Element) => xs.get(overlay as HTMLCanvasElement) ?? []
  }
  const props = (panelId: number): React.ComponentProps<typeof StreamCanvas> => ({
    lanes, view: { t0: 0, t1: 1000 }, live: false, stepSeconds: 1, laneHeight: 44, scrollTop: 0,
    limits: { minMs: 100, maxMs: 1e9 }, compact: false, selectedKey: null, trace: [], isDimmed: () => false,
    colourOfValue: () => '#000000', onView: () => {}, onSelect: () => {}, panelId,
  })

  it('draws the other panel\'s hover as a crosshair without re-rendering the canvas', () => {
    const crosshairs = mockCrosshairs()
    let commits = 0
    render(<>
      <StreamCanvas {...props(0)} />
      <Profiler id="other" onRender={() => { commits++ }}><StreamCanvas {...props(1)} /></Profiler>
    </>)
    const [c0] = screen.getAllByTestId('stream-canvas')
    const overlay1 = document.querySelectorAll('.sv-overlay')[1]
    const before = commits
    fireEvent.pointerMove(c0, { clientX: 250, clientY: 100, pointerId: 1 })
    fireEvent.pointerMove(c0, { clientX: 400, clientY: 100, pointerId: 1 })
    expect(streamHoverStore.state).toEqual({ t: 400, panel: 0 })
    expect(crosshairs(overlay1).slice(-2)).toEqual([250.5, 400.5])
    expect(commits).toBe(before)
    fireEvent.pointerLeave(c0.parentElement!)
    expect(streamHoverStore.state).toEqual({ t: null, panel: 0 })
  })

  it('a single canvas (no panelId) never publishes its hover', () => {
    mockCrosshairs()
    render(<StreamCanvas {...props(0)} panelId={undefined} />)
    fireEvent.pointerMove(screen.getByTestId('stream-canvas'), { clientX: 250, clientY: 100, pointerId: 1 })
    expect(streamHoverStore.state).toEqual({ t: null, panel: null })
  })
})

describe('StreamCanvas lane snapshot (Alt-drag preview)', () => {
  it('copies the lane strip from the base canvas, at most 480 x 64 CSS px; null when the lane is unknown or out of view', () => {
    const drawImage = vi.fn()
    // jsdom has no 2D context: give one only to the detached snapshot canvas.
    vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockImplementation(function (this: HTMLCanvasElement) {
      return (this.isConnected ? null : { drawImage }) as unknown as CanvasRenderingContext2D
    } as unknown as HTMLCanvasElement['getContext'])
    const snapshotRef = createRef<((lane: string) => HTMLCanvasElement | null) | null>() as MutableRefObject<((lane: string) => HTMLCanvasElement | null) | null>
    const el = (scrollTop: number, laneHeight = 44) => (
      <StreamCanvas lanes={lanes} view={{ t0: 0, t1: 1000 }} live={false} stepSeconds={1} laneHeight={laneHeight} scrollTop={scrollTop}
        limits={{ minMs: 100, maxMs: 1e9 }} compact={false} selectedKey={null} trace={[]} isDimmed={() => false}
        colourOfValue={() => '#000000'} onView={vi.fn()} onSelect={vi.fn()} snapshotRef={snapshotRef} />)
    const { rerender, unmount } = render(el(0))
    const out = snapshotRef.current!('1')!
    expect([out.width, out.height, out.style.width, out.style.height]).toEqual([480, 44, '480px', '44px'])
    expect(drawImage).toHaveBeenCalledWith(screen.getByTestId('stream-canvas'), 0, AXIS_H + 44, 1000, 44, 0, 0, 480, 44)
    expect(snapshotRef.current!('nope')).toBeNull()
    rerender(el(0, 100))
    expect(snapshotRef.current!('0')!.height).toBe(64)                 // capped at 64 CSS px
    rerender(el(30))
    expect(snapshotRef.current!('0')).toBeNull()                       // scrolled above the axis
    unmount()
    expect(snapshotRef.current).toBeNull()
  })
})

describe('legend highlight and hover colour (spec §2)', () => {
  const coloured: CanvasLane[] = [{ ...lanes[0], events: [{ ...ev(1, 500), colour: 'PAID' }, ev(2, 900)] }]
  const base: StreamCanvasProps = {
    lanes: coloured, view: { t0: 0, t1: 1000 }, live: false, stepSeconds: 1, laneHeight: 44, scrollTop: 0,
    limits: { minMs: 100, maxMs: 1e9 }, compact: false, selectedKey: null, trace: [], isDimmed: () => false,
    colourOfValue: () => '#000000', colourBy: 'messageType', onView: () => {}, onSelect: () => {},
  }
  it('exposes the drawn highlight as data-highlight', () => {
    const { rerender } = render(<StreamCanvas {...base} highlight="PAID" />)
    expect(screen.getByTestId('stream-canvas').dataset.highlight).toBe('PAID')
    rerender(<StreamCanvas {...base} highlight={null} />)
    expect(screen.getByTestId('stream-canvas').dataset.highlight).toBeUndefined()
  })
  it('exposes the events drawn faded by dim chips as data-dimmed and data-dimmed-keys', () => {
    const { rerender } = render(<StreamCanvas {...base} isDimmed={e => e.offset === 2} />)
    const canvas = screen.getByTestId('stream-canvas')
    expect(canvas.dataset.dimmed).toBe('1')
    expect(canvas.dataset.dimmedKeys).toBe(eventKey(ev(2, 900)))
    rerender(<StreamCanvas {...base} isDimmed={() => false} />)
    expect(canvas.dataset.dimmed).toBe('0')
    expect(canvas.dataset.dimmedKeys).toBe('')
  })
  it('reports the colour value of the event under the pointer once per change, (none) for none, null off events', () => {
    const onHoverColour = vi.fn()
    render(<StreamCanvas {...base} onHoverColour={onHoverColour} />)
    const canvas = screen.getByTestId('stream-canvas')
    const y = AXIS_H + 22
    for (const x of [500, 501, 900, 700]) fireEvent.pointerMove(canvas, { clientX: x, clientY: y, pointerId: 1 })
    fireEvent.pointerLeave(canvas.parentElement!)
    expect(onHoverColour.mock.calls.map(c => c[0])).toEqual(['PAID', '(none)', null])
  })
  it('reports null on unmount when it last reported a colour value, and nothing otherwise', () => {
    const onHoverColour = vi.fn()
    const first = render(<StreamCanvas {...base} onHoverColour={onHoverColour} />)
    fireEvent.pointerMove(screen.getByTestId('stream-canvas'), { clientX: 500, clientY: AXIS_H + 22, pointerId: 1 })
    first.unmount()
    expect(onHoverColour.mock.calls.map(c => c[0])).toEqual(['PAID', null])
    onHoverColour.mockClear()
    render(<StreamCanvas {...base} onHoverColour={onHoverColour} />).unmount()
    expect(onHoverColour).not.toHaveBeenCalled()
  })
  it('reports nothing without a colour dimension', () => {
    const onHoverColour = vi.fn()
    render(<StreamCanvas {...base} colourBy={null} onHoverColour={onHoverColour} />)
    fireEvent.pointerMove(screen.getByTestId('stream-canvas'), { clientX: 500, clientY: AXIS_H + 22, pointerId: 1 })
    expect(onHoverColour).not.toHaveBeenCalled()
  })
})
