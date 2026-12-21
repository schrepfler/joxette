// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: Joxette tokens; density bars come from server buckets and stack by colour share.
// No StreamView fonts, logos or broker icons are used.
import { NONE_LANE, type DensityBucket, type StreamEvent } from '../../api/streamTimeline'
import { AXIS_H, eventTime, msPerPx, niceCeil, xAt, type View } from './streamLayout'

const MINUTE = 60_000
const HOUR = 3_600_000

export interface StreamColors {
  bg: string; surface: string; grid: string; rule: string; text: string; muted: string; faint: string
  accent: string; error: string; warn: string; palette: string[]
}

/** Used only when a `--chart-cat-N` token is missing (e.g. tokens.css not loaded). */
const FALLBACK_PALETTE = ['#3182ce', '#38a169', '#d69e2e', '#e53e3e', '#805ad5', '#319795', '#dd6b20', '#d53f8c', '#718096', '#2b6cb0']

/** index.html 688-695: the colours come from the styles, so both themes have one source. */
export function readStreamColors(el: Element = document.documentElement): StreamColors {
  const style = getComputedStyle(el)
  const css = (name: string, fallback: string) => style.getPropertyValue(name).trim() || fallback
  return {
    bg: css('--surface-paper', '#ffffff'),
    surface: css('--surface-raised', '#f9fafb'),
    grid: css('--rule', '#e5e7eb'),
    rule: css('--rule-strong', '#d1d5db'),
    text: css('--ink-primary', '#030712'),
    muted: css('--ink-secondary', '#4b5563'),
    faint: css('--ink-tertiary', '#9ca3af'),
    accent: css('--accent', '#166df8'),
    error: css('--signal-error', '#dc2626'),
    warn: css('--signal-warn-ink', '#b45309'),
    palette: FALLBACK_PALETTE.map((fallback, i) => css(`--chart-cat-${i + 1}`, fallback)),
  }
}

const softShades = new Map<string, string>()
/** index.html 800-806: the bar body is the lane colour at 42 %. */
export function softOf(colour: string, alpha = 0.42): string {
  const cacheKey = `${colour}|${alpha}`
  const hit = softShades.get(cacheKey)
  if (hit) return hit
  let out: string
  const hex = /^#([0-9a-f]{3}|[0-9a-f]{6})$/i.exec(colour)
  const rgb = /^rgba?\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)/i.exec(colour)
  if (hex) {
    const h = hex[1].length === 3 ? hex[1].split('').map(c => c + c).join('') : hex[1]
    const n = parseInt(h, 16)
    out = `rgba(${n >> 16}, ${(n >> 8) & 255}, ${n & 255}, ${alpha})`
  } else if (rgb) {
    out = `rgba(${rgb[1]}, ${rgb[2]}, ${rgb[3]}, ${alpha})`
  } else {
    out = `color-mix(in srgb, ${colour} ${Math.round(alpha * 100)}%, transparent)`
  }
  softShades.set(cacheKey, out)
  return out
}

/** A stable palette slot for a dimension value (FNV-1a), so colours do not move between chunks. */
export function colourIndex(value: string, n: number): number {
  let h = 0x811c9dc5
  for (let i = 0; i < value.length; i++) {
    h ^= value.charCodeAt(i)
    h = Math.imul(h, 0x01000193)
  }
  return (h >>> 0) % Math.max(1, n)
}

/** Palette slots of the `--chart-cat-N` tokens (the canvas palette's length). */
const PALETTE_SLOTS = 10

/**
 * A colour value's legend swatch: its `--chart-cat-N` token (the canvas's slot), or a neutral dashed outline for `(none)`:
 * events without a value are drawn in their lane's colour, so `(none)` has no single colour of its own.
 */
export function swatchCss(value: string): { background: string; borderColor?: string; borderStyle?: string } {
  return value === NONE_LANE
    ? { background: 'transparent', borderColor: 'var(--ink-tertiary)', borderStyle: 'dashed' }
    : { background: `var(--chart-cat-${colourIndex(value, PALETTE_SLOTS) + 1})` }
}

// ---- formatting (index.html 810-832) ------------------------------------------------------
const NUMBER = new Intl.NumberFormat('en-US')
const COMPACT = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 })
const int = (n: number) => NUMBER.format(Math.round(n))
export const short = (n: number): string => (n < 1000 ? int(n) : COMPACT.format(n))
const pad = (n: number, width = 2) => String(n).padStart(width, '0')

export function clock(t: number, precision: 'minute' | 'second' | 'milli'): string {
  const d = new Date(t)
  const base = `${pad(d.getHours())}:${pad(d.getMinutes())}`
  if (precision === 'minute') return base
  const seconds = `${base}:${pad(d.getSeconds())}`
  return precision === 'second' ? seconds : `${seconds}.${pad(d.getMilliseconds(), 3)}`
}

export function duration(ms: number): string {
  if (ms >= HOUR) return `${(ms / HOUR).toFixed(ms >= 10 * HOUR ? 0 : 1)} h`
  if (ms >= MINUTE) return `${(ms / MINUTE).toFixed(ms >= 10 * MINUTE ? 0 : 1)} min`
  if (ms >= 1000) return `${(ms / 1000).toFixed(ms >= 10_000 ? 0 : 1)} s`
  return `${ms.toFixed(ms >= 10 ? 0 : 1)} ms`
}

/** Compact elapsed time for labels: `3h10m`, `22m`, `1m30s`, `0.5s`; at most two units, zero units dropped. */
export function compactDuration(ms: number): string {
  if (ms < MINUTE) return `${Number((ms / 1000).toFixed(1))}s`
  const total = Math.round(ms / 1000)
  const parts: [number, string][] = [
    [Math.floor(total / 86400), 'd'], [Math.floor((total % 86400) / 3600), 'h'],
    [Math.floor((total % 3600) / 60), 'm'], [total % 60, 's'],
  ]
  const first = parts.findIndex(([n]) => n > 0)
  const [lead, next] = [parts[first], parts[first + 1]]
  let out = `${lead[0]}${lead[1]}`
  if (next && next[0] > 0) out += `${next[1] === 'h' ? next[0] : String(next[0]).padStart(2, '0')}${next[1]}`
  return out
}

export function rate(count: number, spanMs: number): string {
  const perSecond = count / (spanMs / 1000)
  if (perSecond >= 100) return `${int(perSecond)}/s`
  if (perSecond >= 1) return `${perSecond.toFixed(1)}/s`
  return `${(perSecond * 60).toFixed(1)}/min`
}

/** index.html 951: the nearest whole device pixel keeps lines sharp while a live view moves. */
export const snap = (x: number, dpr: number): number => Math.round(x * dpr) / dpr

export interface Size { w: number; h: number; dpr: number }

// ---- axis (index.html 968-980) -------------------------------------------------------------
export const AXIS_STEPS = [1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10_000, 30_000, MINUTE, 2 * MINUTE,
  5 * MINUTE, 10 * MINUTE, 30 * MINUTE, HOUR, 2 * HOUR, 4 * HOUR, 12 * HOUR, 24 * HOUR, 7 * 24 * HOUR]

export const axisStep = (perPx: number): number => AXIS_STEPS.find(s => s / perPx >= 110) ?? AXIS_STEPS[AXIS_STEPS.length - 1]

export function drawAxis(ctx: CanvasRenderingContext2D, view: View, size: Size, colors: StreamColors, font: string): void {
  const perPx = msPerPx(view, size.w)
  const step = axisStep(perPx)
  const precision = step >= MINUTE ? 'minute' : step >= 1000 ? 'second' : 'milli'
  const tz = new Date(view.t0).getTimezoneOffset() * -MINUTE     // ticks on round local times
  ctx.font = font
  ctx.textBaseline = 'middle'
  ctx.strokeStyle = colors.grid
  ctx.fillStyle = colors.faint
  ctx.lineWidth = 1
  ctx.beginPath()
  for (let t = Math.ceil((view.t0 + tz) / step) * step - tz; t <= view.t1; t += step) {
    const x = snap(xAt(t, view, size.w), size.dpr) + 0.5
    ctx.moveTo(x, AXIS_H - 6)
    ctx.lineTo(x, size.h)
    ctx.fillText(step >= 24 * HOUR ? new Date(t).toLocaleDateString(undefined, { month: 'short', day: 'numeric' }) : clock(t, precision), x + 6, AXIS_H / 2)
  }
  ctx.stroke()
  ctx.strokeStyle = colors.grid          // --rule (StreamView: --border)
  ctx.beginPath()
  ctx.moveTo(0, AXIS_H - 0.5)
  ctx.lineTo(size.w, AXIS_H - 0.5)
  ctx.stroke()
}

// ---- lanes ---------------------------------------------------------------------------------
/** The alpha of faded events and colour slices: dim chips and the legend highlight share it. */
export const FADED_ALPHA = 0.25

export interface DrawLane {
  top: number
  height: number
  colour: string
  buckets: DensityBucket[]
  events: StreamEvent[]
  colourOf(value: string | null): string
  isDimmed(e: StreamEvent): boolean
  /** The colour value the legend highlights (hover or focus): every other colour value is drawn faded. Null or absent: none. */
  highlight?: string | null
  /** The preview's marks: a miss is drawn hollow, a conflict with an outline (shape, not colour alone). */
  markOf?(e: StreamEvent): 'hollow' | 'outline' | null
  /** The outline's colour (defaults to the event's). */
  markColour?: string
}

const cmpStr = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0)

const sharesCache = new WeakMap<DensityBucket, [string, number][]>()
/** A bucket's positive colour shares in binary (code-unit) order, like the server and streamLayout; cached per bucket. */
export function sharesOf(b: DensityBucket): [string, number][] {
  let hit = sharesCache.get(b)
  if (!hit) {
    hit = Object.entries(b.byColour).filter(([, n]) => n > 0).sort(([a], [c]) => cmpStr(a, c))
    sharesCache.set(b, hit)
  }
  return hit
}

const valuesCache = new WeakMap<DensityBucket[], string[]>()
/** Every colour value of a lane's buckets, in binary order; cached per bucket array. */
function valuesOf(buckets: DensityBucket[]): string[] {
  let hit = valuesCache.get(buckets)
  if (!hit) {
    const all = new Set<string>()
    for (const b of buckets) for (const [v] of sharesOf(b)) all.add(v)
    hit = [...all].sort(cmpStr)
    valuesCache.set(buckets, hit)
  }
  return hit
}

/** First index in [0, n] whose bucket satisfies a predicate that is monotone in `t` (buckets sorted by `t`). */
function firstIndex(buckets: DensityBucket[], pred: (b: DensityBucket) => boolean): number {
  let lo = 0
  let hi = buckets.length
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (pred(buckets[mid])) hi = mid
    else lo = mid + 1
  }
  return lo
}

/**
 * index.html 1040-1085. One bar per server bucket (`lane.buckets` sorted by `t`), square-root
 * scaled to the lane's own nice maximum, stacked bottom-up by colour share (binary order, so
 * stacks never reorder), with a bright 1.5 px top edge in the lane colour. A missing or empty
 * bucket draws nothing: a gap is never a zero bar. One path per colour, then one for the edges.
 *
 * `prevScale` (live only, same step): index.html 1060-1063 hysteresis. The scale drops to a
 * smaller nice step only when 1.25× the peak would also be below the current one. StreamView
 * eases the change over 140 ms; this port switches at once. Returns the scale (events per bar).
 */
export function drawLaneDensity(ctx: CanvasRenderingContext2D, lane: DrawLane, view: View, size: Size, stepMs: number,
  colors: StreamColors, compact: boolean, prevScale: number | null = null): number {
  const buckets = lane.buckets
  const lo = firstIndex(buckets, b => b.t + stepMs > view.t0)
  const hi = Math.max(lo, firstIndex(buckets, b => b.t >= view.t1))
  let peak = 0
  for (let i = lo; i < hi; i++) if (buckets[i].count > peak) peak = buckets[i].count
  if (!(peak > 0)) return 0
  let full = niceCeil(peak)
  if (prevScale && full < prevScale && niceCeil(peak * 1.25) >= prevScale) full = prevScale
  const perPx = msPerPx(view, size.w)
  const bottom = lane.top + lane.height - 3
  const room = lane.height - (compact ? 7 : 16)
  const width = Math.max(1, stepMs / perPx - 1)
  /** A colour value (null: the lane-colour rest) other than the legend's highlight. */
  const faded = (value: string | null) => lane.highlight != null && value !== lane.highlight

  // Pass 1, lane colour: buckets without colour shares, and any count the shares do not cover (on top).
  let any = false
  ctx.beginPath()
  for (let i = lo; i < hi; i++) {
    const b = buckets[i]
    if (!(b.count > 0)) continue
    const height = Math.max(1.5, Math.min(room, Math.sqrt(b.count / full) * room))
    const shares = sharesOf(b)
    let rest = b.count
    for (const [, n] of shares) rest -= n
    if (shares.length === 0) rest = b.count
    if (rest <= 0) continue
    ctx.rect(snap(xAt(b.t, view, size.w), size.dpr), bottom - height, width, height * (rest / b.count))
    any = true
  }
  if (any) {
    ctx.globalAlpha = faded(null) ? FADED_ALPHA : 1
    ctx.fillStyle = softOf(lane.colour)
    ctx.fill()
  }

  // Pass 2, one path per colour value: its slice of each stacked bar.
  for (const value of valuesOf(buckets)) {
    any = false
    ctx.beginPath()
    for (let i = lo; i < hi; i++) {
      const b = buckets[i]
      if (!(b.count > 0)) continue
      const shares = sharesOf(b)
      if (shares.length === 0) continue
      const height = Math.max(1.5, Math.min(room, Math.sqrt(b.count / full) * room))
      let y = bottom
      let rest = b.count
      for (const [v, n] of shares) {
        const h = height * (Math.min(n, rest) / b.count)
        if (v === value) {
          if (h > 0) {
            ctx.rect(snap(xAt(b.t, view, size.w), size.dpr), y - h, width, h)
            any = true
          }
          break
        }
        y -= h
        rest -= n
        if (rest <= 0) break
      }
    }
    if (any) {
      ctx.globalAlpha = faded(value) ? FADED_ALPHA : 1
      // `(none)` is no colour of its own: drawn in the lane colour, like events without a value (the legend's dashed swatch).
      ctx.fillStyle = softOf(value === NONE_LANE ? lane.colour : lane.colourOf(value))
      ctx.fill()
    }
  }
  ctx.globalAlpha = 1

  // Pass 3: the bright top edges.
  ctx.beginPath()
  for (let i = lo; i < hi; i++) {
    const b = buckets[i]
    if (!(b.count > 0)) continue
    const height = Math.max(1.5, Math.min(room, Math.sqrt(b.count / full) * room))
    ctx.rect(snap(xAt(b.t, view, size.w), size.dpr), bottom - height, width, 1.5)
  }
  ctx.fillStyle = lane.colour
  ctx.fill()
  if (!compact) {
    ctx.fillStyle = colors.faint
    ctx.textAlign = 'right'
    ctx.textBaseline = 'top'
    ctx.fillText(`max ${rate(full, stepMs)}`, size.w - 8, lane.top + 4)
    ctx.textAlign = 'left'
  }
  return full
}

/** index.html 1087-1097: a 2 px mark per event, half the lane tall; dimmed events and other colour values than the legend's highlight faded. */
export function drawLaneMarkers(ctx: CanvasRenderingContext2D, lane: DrawLane, view: View, size: Size): void {
  const markH = Math.min(24, Math.round(lane.height * 0.5))
  const y = lane.top + (lane.height - markH) / 2
  for (const e of lane.events) {
    const t = eventTime(e)
    if (t < view.t0 || t >= view.t1) continue
    ctx.globalAlpha = lane.isDimmed(e) || (lane.highlight != null && (e.colour ?? NONE_LANE) !== lane.highlight) ? FADED_ALPHA : 1
    const colour = e.colour === null || e.colour === NONE_LANE ? lane.colour : lane.colourOf(e.colour)
    const x = snap(xAt(t, view, size.w), size.dpr) - 1
    const mark = lane.markOf?.(e) ?? null
    if (mark === 'hollow') {
      ctx.strokeStyle = colour
      ctx.lineWidth = 1
      ctx.strokeRect(x - 1, y + 0.5, 4, markH - 1)
    } else {
      ctx.fillStyle = colour
      ctx.fillRect(x, y, 2, markH)
      if (mark === 'outline') {
        ctx.strokeStyle = lane.markColour ?? colour
        ctx.lineWidth = 1
        ctx.strokeRect(x - 2, y - 2, 6, markH + 4)
      }
    }
  }
  ctx.globalAlpha = 1
}

/** An inline note in the lane: an error with Retry in the gutter, or "not recording". */
export function drawLaneMessage(ctx: CanvasRenderingContext2D, lane: Pick<DrawLane, 'top' | 'height'>, size: Size, text: string, colour: string): void {
  ctx.fillStyle = colour
  ctx.textAlign = 'right'
  ctx.textBaseline = 'bottom'
  ctx.fillText(text, size.w - 8, lane.top + lane.height - 4)
  ctx.textAlign = 'left'
}

/** index.html 1164-1182: the steps joined by a line, each a ring. */
export function drawTrace(ctx: CanvasRenderingContext2D, points: { x: number; y: number }[], colors: StreamColors): void {
  if (points.length < 2) return
  ctx.strokeStyle = colors.accent
  ctx.lineWidth = 1.5
  ctx.beginPath()
  points.forEach((p, i) => (i ? ctx.lineTo(p.x, p.y) : ctx.moveTo(p.x, p.y)))
  ctx.stroke()
  for (const p of points) {
    ctx.beginPath()
    ctx.arc(p.x, p.y, 3.5, 0, Math.PI * 2)
    ctx.fillStyle = colors.bg
    ctx.fill()
    ctx.stroke()
  }
  ctx.lineWidth = 1
}

/** index.html 1183-1186. */
export function drawSelection(ctx: CanvasRenderingContext2D, x: number, y: number, colors: StreamColors): void {
  ctx.beginPath()
  ctx.arc(x, y, 5, 0, Math.PI * 2)
  ctx.fillStyle = colors.accent
  ctx.fill()
}

/** index.html 1154-1162. */
export function drawCrosshair(octx: CanvasRenderingContext2D, x: number, size: Size, colors: StreamColors): void {
  octx.strokeStyle = colors.faint
  octx.globalAlpha = 0.6
  octx.lineWidth = 1
  octx.beginPath()
  octx.moveTo(x + 0.5, AXIS_H)
  octx.lineTo(x + 0.5, size.h)
  octx.stroke()
  octx.globalAlpha = 1
}

/** index.html 1189-1204: the range being dragged out, with its times and span. */
export function drawBrush(octx: CanvasRenderingContext2D, x0: number, x1: number, view: View, size: Size, colors: StreamColors, font: string): void {
  const left = Math.min(x0, x1)
  const right = Math.max(x0, x1)
  const span = (right - left) * msPerPx(view, size.w)
  octx.fillStyle = softOf(colors.accent, 0.14)
  octx.fillRect(left, AXIS_H, right - left, size.h - AXIS_H)
  octx.strokeStyle = colors.accent
  octx.lineWidth = 1
  octx.beginPath()
  octx.moveTo(Math.round(left) + 0.5, AXIS_H)
  octx.lineTo(Math.round(left) + 0.5, size.h)
  octx.moveTo(Math.round(right) + 0.5, AXIS_H)
  octx.lineTo(Math.round(right) + 0.5, size.h)
  octx.stroke()
  const precision = span >= 10 * MINUTE ? 'minute' : span >= 5000 ? 'second' : 'milli'
  const t0 = view.t0 + left * msPerPx(view, size.w)
  const t1 = view.t0 + right * msPerPx(view, size.w)
  const label = `${clock(t0, precision)} → ${clock(t1, precision)}  ·  ${duration(span)}`
  octx.font = font
  octx.textBaseline = 'middle'
  const width = octx.measureText(label).width + 16
  const x = Math.max(4, Math.min(size.w - width - 4, (left + right) / 2 - width / 2))
  octx.fillStyle = colors.surface
  octx.beginPath()
  octx.roundRect(x + 0.5, AXIS_H + 6.5, width, 22, 5)
  octx.fill()
  octx.stroke()
  octx.fillStyle = colors.text
  octx.fillText(label, x + 8, AXIS_H + 18)
}
