// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React component over server data; drag pans and shift-drag selects a range.
import { useCallback, useEffect, useRef, useState } from 'react'
import type { DensityBucket, StreamEvent } from '../../api/streamTimeline'
import {
  AXIS_H, eventKey, eventTime, msPerPx, nearestEvent, panView, timeAt, wheelFactor, xAt, zoomView,
  type SpanLimits, type TraceStep, type View,
} from './streamLayout'
import {
  clock, drawAxis, drawBrush, drawCrosshair, drawLaneDensity, drawLaneMarkers, drawLaneMessage, drawSelection, drawTrace,
  duration, readStreamColors, type Size, type StreamColors,
} from './streamDraw'

export interface CanvasLane {
  key: string
  label: string
  colour: string
  mode: 'density' | 'events'
  buckets: DensityBucket[]
  events: StreamEvent[]
  /** An inline note drawn in the lane ("not recording", "could not load"). */
  message: string | null
}

export interface StreamCanvasProps {
  lanes: CanvasLane[]
  view: View
  live: boolean
  stepSeconds: number
  laneHeight: number
  scrollTop: number
  limits: SpanLimits
  compact: boolean
  selectedKey: string | null
  trace: TraceStep[]
  isDimmed: (e: StreamEvent) => boolean
  colourOfValue: (value: string) => string
  onView: (v: View, how: { remember: boolean; unpin: boolean }) => void
  onSelect: (e: StreamEvent | null) => void
}

interface Press { x: number; y: number; view: View; shift: boolean; dragging: boolean }

const readMono = () => getComputedStyle(document.documentElement).getPropertyValue('--font-mono').trim() || 'ui-monospace, monospace'

/** Keyboard zoom factor and pan fraction (StreamView has no canvas keys; these mirror its wheel and drag). */
const KEY_ZOOM = 0.5
const KEY_PAN = 0.1

export function StreamCanvas(props: StreamCanvasProps) {
  const stageRef = useRef<HTMLDivElement>(null)
  const baseRef = useRef<HTMLCanvasElement>(null)
  const overlayRef = useRef<HTMLCanvasElement>(null)
  const tipRef = useRef<HTMLDivElement>(null)
  const [size, setSize] = useState<Size>({ w: 0, h: 0, dpr: 1 })
  const [theme, setTheme] = useState<{ colors: StreamColors; mono: string }>(() => ({ colors: readStreamColors(), mono: readMono() }))
  const { colors, mono } = theme
  const [hover, setHover] = useState<{ x: number; y: number } | null>(null)
  const [brush, setBrush] = useState<{ x0: number; x1: number } | null>(null)
  const [over, setOver] = useState(false)
  const press = useRef<Press | null>(null)
  const propsRef = useRef(props)
  propsRef.current = props
  const drawnView = useRef<View>(props.view)
  /** The `view` prop seen by the last frame: a held live view keeps its place until the prop itself changes. */
  const seenView = useRef<View>(props.view)

  // index.html 938-949: canvas size follows the stage; backing store in device pixels.
  // ResizeObserver does not fire when only the device pixel ratio changes (window dragged to
  // another screen, browser zoom), so a resolution media query re-measures too.
  useEffect(() => {
    const stage = stageRef.current
    if (!stage) return
    const measure = () => {
      const box = stage.getBoundingClientRect()
      const dpr = window.devicePixelRatio || 1
      setSize(prev => {
        const next = { w: Math.max(50, Math.floor(box.width)), h: Math.max(50, Math.floor(box.height)), dpr }
        return prev.w === next.w && prev.h === next.h && prev.dpr === next.dpr ? prev : next
      })
    }
    measure()
    const ro = new ResizeObserver(measure)
    ro.observe(stage)
    let mq: MediaQueryList | undefined
    const onDpr = () => {
      measure()
      watchDpr()
    }
    const watchDpr = () => {
      mq?.removeEventListener?.('change', onDpr)
      mq = window.matchMedia?.(`(resolution: ${window.devicePixelRatio || 1}dppx)`)
      mq?.addEventListener?.('change', onDpr)
    }
    watchDpr()
    return () => {
      ro.disconnect()
      mq?.removeEventListener?.('change', onDpr)
    }
  }, [])

  // Theme: re-read token colours when <html> class / data-theme or the OS scheme changes.
  useEffect(() => {
    const reread = () => setTheme({ colors: readStreamColors(), mono: readMono() })
    const mo = new MutationObserver(reread)
    mo.observe(document.documentElement, { attributes: true, attributeFilter: ['class', 'data-theme'] })
    const mq = window.matchMedia?.('(prefers-color-scheme: dark)')
    mq?.addEventListener?.('change', reread)
    return () => {
      mo.disconnect()
      mq?.removeEventListener?.('change', reread)
    }
  }, [])

  useEffect(() => {
    for (const c of [baseRef.current, overlayRef.current]) {
      if (!c) continue
      c.width = Math.round(size.w * size.dpr)
      c.height = Math.round(size.h * size.dpr)
      c.getContext('2d')?.setTransform(size.dpr, 0, 0, size.dpr, 0, 0)
    }
  }, [size])

  /**
   * index.html 3061-3071, 888-905: a live view advances by whole device pixels. While the
   * pointer is over the stage it holds where it was last drawn, unless the parent changed the
   * view (a live wheel zoom), which is then taken as is.
   */
  const currentView = useCallback((): View => {
    const p = propsRef.current
    const propChanged = p.view.t0 !== seenView.current.t0 || p.view.t1 !== seenView.current.t1
    seenView.current = p.view
    if (!p.live) return p.view
    if (over) return propChanged ? p.view : drawnView.current
    const span = p.view.t1 - p.view.t0
    const pixel = span / Math.max(1, Math.round(size.w * size.dpr))
    const t0 = Math.floor((Date.now() - span) / pixel) * pixel
    return { t0, t1: t0 + span }
  }, [over, size])

  const laneTop = useCallback((i: number) => AXIS_H + i * propsRef.current.laneHeight - propsRef.current.scrollTop, [])

  // ---- base layer (index.html 987-1140) ----------------------------------------------------
  const draw = useCallback(() => {
    const ctx = baseRef.current?.getContext('2d')
    const p = propsRef.current
    const view = currentView()
    drawnView.current = view
    if (!ctx || size.w === 0) return
    ctx.fillStyle = colors.bg
    ctx.fillRect(0, 0, size.w, size.h)
    drawAxis(ctx, view, size, colors, `11px ${mono}`)
    ctx.save()
    ctx.beginPath()
    ctx.rect(0, AXIS_H, size.w, size.h - AXIS_H)
    ctx.clip()
    ctx.font = `10px ${mono}`
    const centre = new Map<string, number>()
    p.lanes.forEach((lane, i) => {
      const top = laneTop(i)
      centre.set(lane.key, top + p.laneHeight / 2)
      if (top + p.laneHeight <= AXIS_H || top >= size.h) return
      ctx.fillStyle = colors.grid
      ctx.fillRect(0, top + p.laneHeight - 1, size.w, 1)
      const drawLane = {
        top, height: p.laneHeight, colour: lane.colour, buckets: lane.buckets, events: lane.events,
        colourOf: (v: string | null) => (v === null ? lane.colour : p.colourOfValue(v)), isDimmed: p.isDimmed,
      }
      if (lane.mode === 'events') drawLaneMarkers(ctx, drawLane, view, size)
      else drawLaneDensity(ctx, drawLane, view, size, p.stepSeconds * 1000, colors, p.compact)
      if (lane.message) drawLaneMessage(ctx, drawLane, size, lane.message, colors.error)
    })
    const points = p.trace
      .filter(s => centre.has(s.event.lane))
      .map(s => ({ x: xAt(s.t, view, size.w), y: centre.get(s.event.lane)! }))
    drawTrace(ctx, points, colors)
    if (p.selectedKey) {
      for (const lane of p.lanes) {
        if (lane.mode !== 'events') continue
        const e = lane.events.find(ev => eventKey(ev) === p.selectedKey)
        if (e) drawSelection(ctx, xAt(eventTime(e), view, size.w), centre.get(lane.key)!, colors)
      }
    }
    ctx.restore()
  }, [colors, currentView, laneTop, mono, size])

  // ---- overlay (index.html 1154-1162, 1189-1204, 1206-1284) ------------------------------------
  const laneAt = useCallback((y: number) => {
    const p = propsRef.current
    if (y < AXIS_H) return -1
    const i = Math.floor((y - AXIS_H + p.scrollTop) / p.laneHeight)
    return i >= 0 && i < p.lanes.length ? i : -1
  }, [])

  const pickAt = useCallback((x: number, y: number): StreamEvent | null => {
    const p = propsRef.current
    const i = laneAt(y)
    if (i < 0 || p.lanes[i].mode !== 'events') return null
    const view = drawnView.current
    return nearestEvent(p.lanes[i].events, timeAt(x, view, size.w), 6 * msPerPx(view, size.w))
  }, [laneAt, size.w])

  const drawOverlay = useCallback(() => {
    const octx = overlayRef.current?.getContext('2d')
    const tip = tipRef.current
    const view = drawnView.current
    if (octx) {
      octx.clearRect(0, 0, size.w, size.h)
      if (brush) drawBrush(octx, brush.x0, brush.x1, view, size, colors, `11.5px ${mono}`)
      if (hover && !press.current?.dragging) drawCrosshair(octx, hover.x, size, colors)
    }
    if (!tip) return
    const i = hover ? laneAt(hover.y) : -1
    if (!hover || i < 0 || press.current?.dragging) {
      tip.style.display = 'none'
      return
    }
    const p = propsRef.current
    const lane = p.lanes[i]
    let text: string | null
    if (lane.mode === 'events') {
      const e = pickAt(hover.x, hover.y)
      text = e ? `${lane.label} · ${clock(eventTime(e), 'milli')}${e.messageType ? ` · ${e.messageType}` : ''}` : null
    } else {
      const stepMs = p.stepSeconds * 1000
      const t = timeAt(hover.x, view, size.w)
      const b = lane.buckets.find(x => t >= x.t && t < x.t + stepMs)
      const at = `${lane.label} · ${clock(t, msPerPx(view, size.w) >= 1000 ? 'second' : 'milli')}`
      // A missing bucket is a gap (not loaded), not zero: say nothing about a count.
      text = b ? `${at} · ${b.count} events in ${duration(stepMs)}` : at
    }
    if (!text) {
      tip.style.display = 'none'
      return
    }
    tip.textContent = text
    tip.style.display = 'block'
    const y = Math.max(AXIS_H + 2, hover.y - 34)
    tip.style.transform = hover.x > size.w * 0.6
      ? `translate(${hover.x - 12}px, ${y}px) translateX(-100%)`
      : `translate(${hover.x + 12}px, ${y}px)`
  }, [brush, colors, hover, laneAt, mono, pickAt, size])

  const overlayFn = useRef(drawOverlay)
  overlayFn.current = drawOverlay

  // Base layer: redraw when inputs change; while live and not held, a frame loop follows the clock.
  useEffect(() => {
    draw()
    overlayFn.current()
    if (!props.live || over) return
    let raf = 0
    const tick = () => {
      draw()
      overlayFn.current()
      raf = requestAnimationFrame(tick)
    }
    raf = requestAnimationFrame(tick)
    return () => cancelAnimationFrame(raf)
  }, [draw, props, over])

  // Overlay only (hover, brush): the base layer is not redrawn for a pointer move.
  useEffect(() => {
    drawOverlay()
  }, [drawOverlay])

  // ---- pointer and wheel (index.html 1820-1876) ------------------------------------------------
  const at = (e: { clientX: number; clientY: number }) => {
    const box = baseRef.current!.getBoundingClientRect()
    return { x: e.clientX - box.left, y: e.clientY - box.top }
  }

  useEffect(() => {
    const canvas = baseRef.current
    if (!canvas) return
    // Wheel and trackpad pinch (ctrlKey + deltaY) zoom around the cursor; horizontal scroll pans.
    const onWheel = (e: WheelEvent) => {
      e.preventDefault()
      const p = propsRef.current
      const view = drawnView.current
      const box = canvas.getBoundingClientRect()
      const x = e.clientX - box.left
      if (Math.abs(e.deltaX) > Math.abs(e.deltaY)) {
        p.onView(panView(view, e.deltaX, size.w), { remember: false, unpin: true })
        return
      }
      // index.html 874-883: zooming a live view changes how much history shows; the right edge stays.
      const z = zoomView(view, wheelFactor(e.deltaY), p.live ? size.w : x, size.w, p.limits)
      p.onView(p.live ? { t0: view.t1 - (z.t1 - z.t0), t1: view.t1 } : z, { remember: false, unpin: false })
    }
    canvas.addEventListener('wheel', onWheel, { passive: false })
    return () => canvas.removeEventListener('wheel', onWheel)
  }, [size.w])

  const onPointerDown = (e: React.PointerEvent<HTMLCanvasElement>) => {
    if (e.button !== 0 || e.ctrlKey) return
    const { x, y } = at(e)
    press.current = { x, y, view: drawnView.current, shift: e.shiftKey, dragging: false }
    try {
      e.currentTarget.setPointerCapture(e.pointerId)
    } catch {
      // pointer already gone
    }
  }

  const onPointerMove = (e: React.PointerEvent<HTMLCanvasElement>) => {
    const point = at(e)
    setHover(point)
    const pr = press.current
    if (!pr) return
    if (!pr.dragging && Math.abs(point.x - pr.x) <= 3) return
    pr.dragging = true
    if (pr.shift) {
      setBrush({ x0: pr.x, x1: Math.max(0, Math.min(size.w, point.x)) })
    } else {
      // Only a real drag is user intent: it unpins a live view (index.html 1842).
      propsRef.current.onView(panView(pr.view, pr.x - point.x, size.w), { remember: false, unpin: true })
    }
  }

  const onPointerUp = (e: React.PointerEvent<HTMLCanvasElement>) => {
    const pr = press.current
    press.current = null
    setBrush(null)
    if (!pr) return
    const p = propsRef.current
    const point = at(e)
    if (!pr.dragging) {
      p.onSelect(pickAt(point.x, point.y))
      return
    }
    if (pr.shift) {
      const view = drawnView.current
      const x1Clamped = Math.max(0, Math.min(size.w, point.x))
      const x0 = Math.min(pr.x, x1Clamped)
      const x1 = Math.max(pr.x, x1Clamped)
      if (x1 - x0 >= 4) p.onView({ t0: timeAt(x0, view, size.w), t1: timeAt(x1, view, size.w) }, { remember: true, unpin: true })
    }
  }

  const onDoubleClick = (e: React.MouseEvent<HTMLCanvasElement>) => {
    const p = propsRef.current
    const { x, y } = at(e)
    const i = laneAt(y)
    if (i >= 0 && p.lanes[i].mode === 'events') return
    p.onView(zoomView(drawnView.current, 0.2, x, size.w, p.limits), { remember: true, unpin: true })
  }

  /**
   * Keyboard on the focused canvas: + / - zoom (around the centre, or the right edge while
   * live, which stays live), Shift+← / Shift+→ pan by a tenth (unpins, like a drag).
   * Plain arrows and Esc are left to the page, which steps the selection.
   */
  const onKeyDown = (e: React.KeyboardEvent<HTMLCanvasElement>) => {
    const p = propsRef.current
    const view = drawnView.current
    if (e.key === '+' || e.key === '=' || e.key === '-' || e.key === '_') {
      e.preventDefault()
      const factor = e.key === '-' || e.key === '_' ? 1 / KEY_ZOOM : KEY_ZOOM
      const z = zoomView(view, factor, p.live ? size.w : size.w / 2, size.w, p.limits)
      p.onView(p.live ? { t0: view.t1 - (z.t1 - z.t0), t1: view.t1 } : z, { remember: false, unpin: false })
    } else if (e.shiftKey && (e.key === 'ArrowLeft' || e.key === 'ArrowRight')) {
      e.preventDefault()
      const dx = (e.key === 'ArrowLeft' ? -1 : 1) * size.w * KEY_PAN
      p.onView(panView(view, dx, size.w), { remember: false, unpin: true })
    }
  }

  const modes = new Set(props.lanes.map(l => l.mode))
  const mode = modes.size === 0 ? 'density' : modes.size === 1 ? [...modes][0] : 'mixed'
  const span = props.view.t1 - props.view.t0
  const label = Number.isFinite(span) && span > 0
    ? `Timeline of ${props.lanes.length} lane${props.lanes.length === 1 ? '' : 's'}, ${duration(span)} from `
      + `${new Date(props.view.t0).toLocaleString()} to ${new Date(props.view.t1).toLocaleString()}`
      + `${props.live ? ', live' : ''}. Drag to pan, shift-drag to zoom to a range, wheel or + and - to zoom.`
    : 'Timeline of events per lane'

  return (
    <div ref={stageRef} className="sv-stage" onPointerEnter={() => setOver(true)} onPointerLeave={() => { setOver(false); setHover(null) }}>
      <canvas
        ref={baseRef}
        className="sv-canvas"
        role="img"
        tabIndex={0}
        aria-label={label}
        data-testid="stream-canvas"
        data-view-from={String(Math.round(props.view.t0))}
        data-view-to={String(Math.round(props.view.t1))}
        data-step={String(props.stepSeconds)}
        data-mode={mode}
        data-lane-height={String(props.laneHeight)}
        data-lanes={String(props.lanes.length)}
        onPointerDown={onPointerDown}
        onPointerMove={onPointerMove}
        onPointerUp={onPointerUp}
        onPointerCancel={() => { press.current = null; setBrush(null) }}
        onDoubleClick={onDoubleClick}
        onKeyDown={onKeyDown}
      />
      <canvas ref={overlayRef} className="sv-canvas sv-overlay" aria-hidden="true" />
      <div ref={tipRef} className="sv-tip" role="tooltip" />
    </div>
  )
}
