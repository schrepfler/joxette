// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: an ordinal sequence view (one row per entity, equal-width event chips under segment bars) reusing
// StreamCanvas's resize/DPR handling, overlay, tooltip and theme reads; only the viewport is drawn, and a hidden list
// mirrors the visible elements for the keyboard and assistive technology.
import { useCallback, useEffect, useId, useImperativeHandle, useLayoutEffect, useMemo, useRef, useState, type Ref } from 'react'
import type { SolSequenceExample } from '../../api/client'
import type { SolTagColor } from '../sol-colors'
import {
  BARCODE_METRICS, CHIP_METRICS, CONTEXT, elementKey, elementOrder, fieldColumns, fieldText, firstRowOf, hitTest, layoutSequences, moveFocus,
  rectOf, remapRow, rowHeaderW, type LaidBar, type LaidRow, type LayoutMode, type SeqEdge, type SeqElement, type SeqMetrics,
  type SeqView, type SequenceLayout, type SplitView, type StepHighlight,
} from './sequenceLayout'
import { FADED_ALPHA, readStreamColors, snap, type Size, type StreamColors } from './streamDraw'
import { inkFor, isDarkPage } from './sunburstLayout'
import { washOn } from '../sol-colors'

export interface SequenceCanvasProps {
  examples: SolSequenceExample[]
  tagColors: Record<string, SolTagColor>
  folded: ReadonlySet<number>
  /** Pending autoquery or a stale error: drawn faded, exposed as `data-dimmed`. */
  dimmed: boolean
  selected: SeqElement | null
  /** Events selected together, in order: chips of one row. */
  run?: SeqChip[]
  /** Shift-click or Shift+arrow made, changed or (null) ended a run. */
  onRun?(run: SeqChip[] | null): void
  onSelect(e: SeqElement | null): void
  /** Right-click, Enter, Shift+F10 or the ContextMenu key; `anchor` in client coordinates. */
  onMenu(e: SeqElement, anchor: DOMRect): void
  emptyText: string
  /** Lets the editor hand keyboard focus back to an element (after its menu closes). */
  handleRef?: Ref<SequenceCanvasHandle>
  /** `replayed` (default) or the recorded events with removed ones shown struck through. */
  view?: SeqView
  /** `barcode`: unlabelled colour strips, the hidden list keeps the full labels. */
  density?: 'chips' | 'barcode'
  /** Example indices to show, in order (default: all). */
  rows?: number[]
  /** A step of the sequence model: the chips, folds and bars of other steps are drawn faded. */
  highlight?: StepHighlight | null
  /**
   * The scroller came within one viewport height of the bottom. Fires once per approach: again only after scrolling
   * away and back, or when new examples arrive. `scroll`: a user scroll brought the end into view (also a scroll while
   * still near the end after an `auto` call); `auto`: it was in view already (mount, new examples, resize).
   */
  onReachEnd?: (reason: 'scroll' | 'auto') => void
  /** The rows' vertical scroll offset, on every scroll. */
  onScrollTop?: (top: number) => void
  /** How rows are laid out (default `full`); a mode that aligns scrolls to the first tags on a new result. */
  mode?: LayoutMode
  /** Colours the events by their name instead of their step's tag. */
  eventColours?: Record<string, SolTagColor>
  /** The entities kept on top: their rows are marked. */
  pins?: readonly string[]
  /** Edge folds the user opened (in every row). */
  openEdges?: ReadonlySet<SeqEdge>
  /** `markers` (default): a thin line and a label tab per tag, a hairline for the rest; `bars`: full labelled bars. */
  marks?: 'bars' | 'markers'
  /** How `match split` pieces show (default `dividers`; the Recorded view acts as `off`). */
  split?: SplitView
}

/** Chips of context left of the align column after the initial scroll in `align`. */
const ALIGN_LEAD_CHIPS = 3

export interface SequenceCanvasHandle {
  /** Focuses `e`'s list item when it still exists, else the list's tabbable item. */
  focusElement(e: SeqElement | null): void
  /** Scrolls the rows to `top` (a saved offset). */
  restoreScroll(top: number): void
  /** Scrolls `example`'s first laid row (rows mode: its first piece) into view; false when it isn't laid. */
  revealExample(example: number): boolean
}

export type SeqChip = Extract<SeqElement, { kind: 'chip' }>

type NavKey = 'ArrowLeft' | 'ArrowRight' | 'ArrowUp' | 'ArrowDown' | 'Home' | 'End'
const NAV_KEYS = new Set<string>(['ArrowLeft', 'ArrowRight', 'ArrowUp', 'ArrowDown', 'Home', 'End'])

const readMono = () => getComputedStyle(document.documentElement).getPropertyValue('--font-mono').trim() || 'ui-monospace, monospace'

/** The visible rows' range for a viewport, inclusive. */
function visibleRows(layout: SequenceLayout, top: number, h: number): [number, number] {
  if (layout.rows.length === 0) return [0, -1]
  const rowH = layout.metrics.rowH
  const first = Math.max(0, Math.floor(top / rowH))
  const last = Math.min(layout.rows.length - 1, Math.floor((top + Math.max(1, h) - 1) / rowH))
  return [first, last]
}

function fit(ctx: CanvasRenderingContext2D, text: string, maxW: number): string {
  if (maxW <= 0) return ''
  if (ctx.measureText(text).width <= maxW) return text
  let lo = 0
  let hi = text.length
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1
    if (ctx.measureText(text.slice(0, mid) + '…').width <= maxW) lo = mid
    else hi = mid - 1
  }
  return lo === 0 ? '' : text.slice(0, lo) + '…'
}

function toDomRect(x: number, y: number, w: number, h: number): DOMRect {
  if (typeof DOMRect === 'function') return new DOMRect(x, y, w, h)
  return { x, y, width: w, height: h, left: x, top: y, right: x + w, bottom: y + h, toJSON: () => ({}) } as DOMRect
}

export function SequenceCanvas(props: SequenceCanvasProps) {
  const {
    examples, tagColors, folded, dimmed, selected, view, density, rows, highlight, mode = 'full', openEdges, marks = 'markers',
    split = 'dividers', eventColours, pins,
  } = props
  const effSplit: SplitView = view === 'recorded' ? 'off' : split
  /** The field columns of the shown examples. */
  const columns = useMemo(
    () => fieldColumns(rows ? rows.map(r => examples[r]).filter(e => e !== undefined) : examples, effSplit),
    [examples, rows, effSplit])
  const layout = useMemo(
    () => layoutSequences(examples, tagColors, folded, {
      view, rows, metrics: density === 'barcode' ? BARCODE_METRICS : CHIP_METRICS, mode, openEdges, split: effSplit,
      fields: columns.shown, eventColours,
    }),
    [eventColours, examples, tagColors, folded, view, density, rows, mode, openEdges, effSplit, columns])
  const m = layout.metrics
  /** Room right of the widest row for a "+k more pieces" mark. */
  const width = layout.width + (layout.rows.some(r => r.more > 0) ? MORE_W : 0)
  /** Label tabs drawn (markers mode with labels), exposed as `data-tab-count`. */
  const tabCount = marks === 'markers' && m.labels ? layout.rows.reduce((n, r) => n + r.bars.filter(b => b.tab).length, 0) : 0
  /** The row header's width: entity plus field columns. */
  const hw = rowHeaderW(layout)
  const scrollRef = useRef<HTMLDivElement>(null)
  const baseRef = useRef<HTMLCanvasElement>(null)
  const overlayRef = useRef<HTMLCanvasElement>(null)
  const tipRef = useRef<HTMLDivElement>(null)
  const listRef = useRef<HTMLUListElement>(null)
  const tipId = useId()
  const [size, setSize] = useState<Size>({ w: 0, h: 0, dpr: 1 })
  const [scroll, setScroll] = useState({ left: 0, top: 0 })
  /** The scrollTop of the last vertical scroll seen (or set): a scroll event at the same top moved only sideways. */
  const lastTop = useRef(0)
  const [theme, setTheme] = useState<{ colors: StreamColors; mono: string }>(() => ({ colors: readStreamColors(), mono: readMono() }))
  /** `divider`: the tip of a piece divider under the pointer (in the band above the chips). */
  const [hover, setHover] = useState<{ x: number; y: number; el: SeqElement | null; divider?: string } | null>(null)
  /** The focused element and the rows it was focused in: a relayout (filter, split) follows its example and piece. */
  const [focusAt, setFocusAt] = useState<{ el: SeqElement; rows: LaidRow[] } | null>(null)
  const focus = useMemo(() => {
    if (!focusAt || focusAt.rows === layout.rows) return focusAt?.el ?? null
    const to = remapRow(focusAt.rows, layout.rows, focusAt.el.row)
    return to === null ? null : { ...focusAt.el, row: to }
  }, [focusAt, layout])
  const setFocus = (el: SeqElement | null) => setFocusAt(el ? { el, rows: layout.rows } : null)
  const [listFocused, setListFocused] = useState(false)
  /** The element whose list item should take DOM focus after the next render. */
  const pendingFocus = useRef<string | null>(null)
  const propsRef = useRef(props)
  propsRef.current = props
  const empty = examples.length === 0

  // ---- a run of events ----
  const { run } = props
  const runKeys = useMemo(() => new Set((run ?? []).map(elementKey)), [run])
  /** Where the run started: its other end moves. */
  const runAnchor = useRef<string | null>(null)
  const chipsOf = (row: number) => (layout.rows[row]?.chips ?? []).map(c => c.el)
  /** Selects the events from the run's start (else `from`) to `to`; events hidden in a fold between them can't be part of it. */
  const extendRun = (from: SeqElement | null, to: SeqElement) => {
    if (to.kind !== 'chip' || !propsRef.current.onRun) return
    const chips = chipsOf(to.row)
    const at = (key: string | null) => chips.findIndex(c => elementKey(c) === key)
    let start = run?.length ? at(runAnchor.current) : -1
    if (start < 0) start = from?.kind === 'chip' ? at(elementKey(from)) : -1
    const end = at(elementKey(to))
    if (start < 0) start = end
    const els = chips.slice(Math.min(start, end), Math.max(start, end) + 1)
    if (!els.every((e): e is SeqChip => e.kind === 'chip')) return
    runAnchor.current = elementKey(chips[start])
    propsRef.current.onRun(els)
  }
  const select = (el: SeqElement | null) => {
    propsRef.current.onRun?.(null)
    propsRef.current.onSelect(el)
  }

  // A focus that no longer exists in the layout (new result, refolded) is dropped.
  const focusValid = focus !== null && elementOrder(layout, focus.row).some(e => elementKey(e) === elementKey(focus))
  const current = focusValid ? focus : null

  // StreamCanvas: size follows the container; backing store in device pixels; a DPR change re-measures.
  useEffect(() => {
    const el = scrollRef.current
    if (!el) return
    const measure = () => {
      const box = el.getBoundingClientRect()
      const dpr = window.devicePixelRatio || 1
      setSize(prev => {
        const next = { w: Math.max(0, Math.floor(box.width)), h: Math.max(0, Math.floor(box.height)), dpr }
        return prev.w === next.w && prev.h === next.h && prev.dpr === next.dpr ? prev : next
      })
    }
    measure()
    const ro = new ResizeObserver(measure)
    ro.observe(el)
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
  }, [empty])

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

  const stageW = Math.min(size.w, width)
  const stageH = Math.min(size.h, layout.height)

  useEffect(() => {
    for (const c of [baseRef.current, overlayRef.current]) {
      if (!c) continue
      c.width = Math.round(stageW * size.dpr)
      c.height = Math.round(stageH * size.dpr)
      c.getContext('2d')?.setTransform(size.dpr, 0, 0, size.dpr, 0, 0)
    }
  }, [stageW, stageH, size.dpr])

  const [firstRow, lastRow] = visibleRows(layout, scroll.top, size.h)

  // ---- horizontal start: the align column -------------------------------------------------------------
  // A new result, mode or density starts with the align column a few chips right of the header (or at the start when
  // nothing aligns). Within the same result (an appended page, an edge unfolded, the other view) a moved align column
  // shifts the scroll by as much, so the chips in view stay put. Only `scrollLeft` is touched: a restored
  // `scrollTop` stays.
  const alignPrev = useRef<{ examples: SolSequenceExample[]; mode: LayoutMode; metrics: SeqMetrics; alignX: number | null } | null>(null)
  useLayoutEffect(() => {
    const prev = alignPrev.current
    alignPrev.current = { examples, mode, metrics: m, alignX: layout.alignX }
    const el = scrollRef.current
    if (!el || examples.length === 0) return
    const sameResult = prev !== null && prev.mode === mode && prev.metrics === m && prev.examples.length > 0
      && examples.length >= prev.examples.length && prev.examples.every((e, i) => examples[i] === e)
    let left: number
    if (!sameResult) {
      // `both`: one fold chip plus the context stay left of the column; `align`: a few chips
      const lead = mode === 'both' ? m.foldW + m.chipGap + CONTEXT * (m.chipW + m.chipGap) : ALIGN_LEAD_CHIPS * (m.chipW + m.chipGap)
      left = layout.alignX === null ? 0 : Math.max(0, layout.alignX - hw - lead)
    } else if (prev.alignX !== null && layout.alignX !== null && prev.alignX !== layout.alignX) {
      left = Math.max(0, el.scrollLeft + layout.alignX - prev.alignX)
    } else {
      return
    }
    if (el.scrollLeft !== left) el.scrollLeft = left
    const l = el.scrollLeft
    setScroll(s => (s.left === l ? s : { ...s, left: l }))
  }, [examples, mode, m, hw, layout.alignX])

  // ---- end of the rows: once per approach, re-armed by scrolling away or by new examples -------------
  const nearEnd = !empty && size.h > 0 && layout.height - (scroll.top + size.h) <= size.h
  const reachArmed = useRef(true)
  const reachExamples = useRef(examples)
  /** A user scroll event since the last run of the effect below. */
  const userScrolled = useRef(false)
  /** The last call was `auto`: a user scroll near the end may still ask once, as a scroll. */
  const lastReachAuto = useRef(false)
  useEffect(() => {
    const fresh = reachExamples.current !== examples
    const scrolled = userScrolled.current
    userScrolled.current = false
    if (fresh) {
      reachExamples.current = examples
      reachArmed.current = true
    }
    if (!nearEnd) {
      reachArmed.current = true
      return
    }
    if (!reachArmed.current && scrolled && lastReachAuto.current && !fresh) reachArmed.current = true
    if (reachArmed.current) {
      reachArmed.current = false
      const reason = scrolled && !fresh ? 'scroll' : 'auto'
      lastReachAuto.current = reason === 'auto'
      propsRef.current.onReachEnd?.(reason)
    }
  }, [nearEnd, examples, scroll])

  // ---- base layer: only the rows and chips intersecting the viewport ----------------------------
  useEffect(() => {
    const ctx = baseRef.current?.getContext('2d')
    if (!ctx || stageW === 0 || stageH === 0) return
    const { colors, mono } = theme
    const dark = isDarkPage(colors.bg)
    const dpr = size.dpr
    ctx.globalAlpha = 1
    ctx.fillStyle = colors.bg
    ctx.fillRect(0, 0, stageW, stageH)
    ctx.globalAlpha = dimmed ? FADED_ALPHA : 1
    ctx.textBaseline = 'middle'
    const left = scroll.left
    const base = dimmed ? FADED_ALPHA : 1
    const alphaFor = (on: StepHighlight | null, step: StepHighlight | null, removed: boolean) =>
      (removed || (on != null && step !== on) ? FADED_ALPHA * base : base)
    for (let r = firstRow; r <= lastRow; r++) {
      const row = layout.rows[r]
      const y0 = row.y - scroll.top
      // an unmatched sequence has no steps to tell apart: a highlight leaves it as it is
      const on = examples[row.example]?.segments.length ? highlight ?? null : null
      ctx.save()
      ctx.beginPath()
      ctx.rect(hw, 0, stageW - hw, stageH)
      ctx.clip()
      ctx.font = `600 10px ${mono}`
      for (const b of row.bars) {
        const x = b.x - left
        if (x + b.w < hw || x > stageW) continue
        ctx.globalAlpha = alphaFor(on, b.step, false)
        if (marks === 'markers') {
          drawMarker(ctx, b, x, y0, m, colors, mono, dpr)
          continue
        }
        ctx.fillStyle = b.colour.strong
        ctx.fillRect(snap(x, dpr), snap(y0 + m.barTop, dpr), snap(b.w, dpr), m.barH)
        if (m.labels) {
          ctx.fillStyle = dark ? inkFor(b.colour.strong, colors.text) : colors.bg
          ctx.fillText(fit(ctx, b.label, b.w - 6), x + 3, y0 + m.barTop + m.barH / 2)
        }
      }
      ctx.font = `10px ${mono}`
      for (const c of row.chips) {
        const x = c.x - left
        if (x + c.w < hw || x > stageW) continue
        const fold = c.el.kind === 'fold'
        ctx.globalAlpha = alphaFor(on, c.step, c.removed)
        ctx.fillStyle = m.labels ? washOn(c.colour, dark) : c.colour.strong
        ctx.fillRect(snap(x, dpr), snap(y0 + m.chipTop, dpr), snap(c.w, dpr), m.chipH)
        if (m.labels) {
          ctx.strokeStyle = fold ? colors.muted : colors.grid
          ctx.setLineDash(fold ? [3, 2] : [])
          ctx.strokeRect(snap(x, dpr) + 0.5, snap(y0 + m.chipTop, dpr) + 0.5, snap(c.w, dpr) - 1, m.chipH - 1)
          ctx.setLineDash([])
          ctx.fillStyle = fold ? colors.muted : colors.text
          ctx.fillText(fit(ctx, c.label, c.w - 8), x + 4, y0 + m.chipTop + m.chipH / 2)
        }
        if (c.removed) {
          ctx.fillStyle = colors.muted
          ctx.fillRect(snap(x, dpr), snap(y0 + m.chipTop + m.chipH / 2, dpr), snap(c.w, dpr), 1)
        }
      }
      // Piece dividers: dashed, in the chip gap before the piece's first chip; the split_index above (Examples only).
      ctx.globalAlpha = base
      for (const d of row.dividers) {
        const x = snap(d.x - left - m.chipGap / 2, dpr)
        if (x < hw || x > stageW) continue
        ctx.strokeStyle = colors.muted
        ctx.lineWidth = 2
        ctx.setLineDash([3, 2])
        ctx.beginPath()
        ctx.moveTo(x, y0 + (m.labels ? m.barTop + m.barH : m.barTop))
        ctx.lineTo(x, y0 + m.chipTop + m.chipH)
        ctx.stroke()
        ctx.setLineDash([])
        ctx.lineWidth = 1
        if (m.labels) {
          ctx.fillStyle = colors.muted
          ctx.font = `9px ${mono}`
          ctx.textAlign = 'center'
          ctx.fillText(d.label, x, y0 + m.barTop + m.barH / 2)
          ctx.textAlign = 'start'
        }
      }
      if (row.more > 0 && m.labels) {
        const lastChip = row.chips.at(-1)
        const x = (lastChip ? lastChip.x + lastChip.w : hw + left) + 6 - left
        if (x < stageW) {
          ctx.fillStyle = colors.muted
          ctx.font = `10px ${mono}`
          ctx.fillText(moreText(row.more), x, y0 + m.chipTop + m.chipH / 2)
        }
      }
      ctx.restore()
      // The header column stays put while the chips scroll under it.
      ctx.globalAlpha = base
      const textY = m.labels ? y0 + m.chipTop + m.chipH / 2 : y0 + m.rowH / 2
      ctx.fillStyle = colors.muted
      ctx.font = m.labels ? `11px ${mono}` : `9px ${mono}`
      ctx.fillText(fit(ctx, pins?.includes(row.entityId) ? `▲ ${row.entityId}` : row.entityId, m.headerW - 12), 6, textY)
      // Field cells: the value as text, cut with … to the column.
      ctx.fillStyle = colors.text
      ctx.font = m.labels ? `10px ${mono}` : `9px ${mono}`
      layout.fields.forEach((f, i) => {
        const v = row.fields[f]
        if (v === undefined) return
        ctx.fillText(fit(ctx, fieldText(v), m.fieldW - 8), m.headerW + i * m.fieldW + 4, textY)
      })
      ctx.fillStyle = colors.grid
      ctx.fillRect(0, snap(y0 + m.rowH - 1, dpr), stageW, 1)
    }
    ctx.globalAlpha = 1
  }, [layout, examples, m, hw, highlight, scroll, size.dpr, stageW, stageH, theme, dimmed, firstRow, lastRow, marks, pins])

  /** An element's rectangle in viewport coordinates (the header column does not scroll sideways). */
  const viewRect = useCallback((e: SeqElement) => {
    const r = rectOf(layout, e)
    return { x: e.kind === 'row' ? r.x : r.x - scroll.left, y: r.y - scroll.top, w: r.w, h: r.h }
  }, [layout, scroll])

  // ---- overlay: hover, selection, focus ring ---------------------------------------------------
  useEffect(() => {
    const octx = overlayRef.current?.getContext('2d')
    if (octx && stageW > 0) {
      const { colors } = theme
      octx.clearRect(0, 0, stageW, stageH)
      const outline = (e: SeqElement, colour: string, width: number, dash: number[]) => {
        const r = viewRect(e)
        octx.strokeStyle = colour
        octx.lineWidth = width
        octx.setLineDash(dash)
        octx.strokeRect(r.x + width / 2, r.y + width / 2, r.w - width, r.h - width)
      }
      if (hover?.el) outline(hover.el, colors.muted, 1, [])
      if (selected && !run?.length) outline(selected, colors.accent, 2, [])
      if (run?.length) {
        const a = viewRect(run[0])
        const b = viewRect(run[run.length - 1])
        octx.strokeStyle = colors.accent
        octx.lineWidth = 2
        octx.setLineDash([])
        octx.strokeRect(a.x + 1, a.y + 1, b.x + b.w - a.x - 2, a.h - 2)
      }
      if (listFocused && current) outline(current, colors.accent, 2, [4, 2])
      octx.setLineDash([])
    }
    const tip = tipRef.current
    if (!tip) return
    const text = hover?.divider ?? (hover?.el ? tipOf(layout, examples, hover.el) : null)
    if (!hover || !text) {
      tip.style.display = 'none'
      return
    }
    tip.textContent = text
    tip.style.display = 'block'
    const y = Math.max(2, hover.y - 34)
    tip.style.transform = hover.x > stageW * 0.6
      ? `translate(${hover.x - 12}px, ${y}px) translateX(-100%)`
      : `translate(${hover.x + 12}px, ${y}px)`
  }, [hover, selected, run, current, listFocused, layout, examples, viewRect, theme, stageW, stageH])

  // ---- pointer -----------------------------------------------------------------------------------
  const pick = (e: { clientX: number; clientY: number }): SeqElement | null => {
    const box = baseRef.current!.getBoundingClientRect()
    const vx = e.clientX - box.left
    const vy = e.clientY - box.top
    const el = scrollRef.current
    const x = vx < hw ? vx : vx + (el?.scrollLeft ?? 0)
    return hitTest(layout, x, vy + (el?.scrollTop ?? 0))
  }

  /** The tip of a piece divider within 4 px of the pointer, in the band above the chips. */
  const dividerTip = (e: { clientX: number; clientY: number }): string | undefined => {
    const box = baseRef.current!.getBoundingClientRect()
    const vx = e.clientX - box.left
    if (vx < hw) return undefined
    const el = scrollRef.current
    const x = vx + (el?.scrollLeft ?? 0)
    const y = e.clientY - box.top + (el?.scrollTop ?? 0)
    const row = layout.rows[Math.floor(y / m.rowH)]
    if (!row || y - row.y >= m.chipTop) return undefined
    const d = row.dividers.find(v => Math.abs(v.x - m.chipGap / 2 - x) <= 4)
    return d ? d.tip || `split_index ${d.label}` : undefined
  }

  const anchorOf = (e: SeqElement): DOMRect => {
    const box = (baseRef.current ?? scrollRef.current)?.getBoundingClientRect()
    const r = viewRect(e)
    return toDomRect((box?.left ?? 0) + r.x, (box?.top ?? 0) + r.y, r.w, r.h)
  }

  // ---- keyboard: the hidden list -------------------------------------------------------------------
  /** Scrolls so `e` is fully in view (chips clear of the sticky header column). */
  const scrollIntoView = (e: SeqElement) => {
    const el = scrollRef.current
    if (!el) return
    const r = rectOf(layout, e)
    let top = el.scrollTop
    let left = el.scrollLeft
    const rowTop = Math.max(0, e.row) * m.rowH
    if (rowTop < top) top = rowTop
    else if (rowTop + m.rowH > top + size.h) top = rowTop + m.rowH - size.h
    if (e.kind !== 'row') {
      if (r.x - left < hw) left = r.x - hw
      else if (r.x + r.w > left + size.w) left = r.x + r.w - size.w
    }
    top = Math.max(0, top)
    left = Math.max(0, left)
    if (top !== el.scrollTop) el.scrollTop = top
    if (left !== el.scrollLeft) el.scrollLeft = left
    setScroll(s => (s.top === top && s.left === left ? s : { top, left }))
  }

  const onItemKeyDown = (ev: React.KeyboardEvent<HTMLButtonElement>, el: SeqElement) => {
    const by = ev.key === 'ArrowRight' ? 1 : ev.key === 'ArrowLeft' ? -1 : 0
    if (ev.shiftKey && by !== 0 && el.kind === 'chip' && propsRef.current.onRun) {
      ev.preventDefault()
      const chips = chipsOf(el.row)
      const next = chips[chips.findIndex(c => elementKey(c) === elementKey(el)) + by]
      if (next?.kind !== 'chip') return
      extendRun(el, next)
      pendingFocus.current = elementKey(next)
      setFocus(next)
      scrollIntoView(next)
    } else if (ev.key === 'Escape' && run?.length) {
      ev.preventDefault()
      propsRef.current.onRun?.(null)
    } else if (NAV_KEYS.has(ev.key)) {
      ev.preventDefault()
      const next = moveFocus(layout, el, ev.key as NavKey)
      pendingFocus.current = elementKey(next)
      setFocus(next)
      scrollIntoView(next)
    } else if (ev.key === 'Enter' || ev.key === 'ContextMenu' || (ev.key === 'F10' && ev.shiftKey)) {
      ev.preventDefault()
      scrollIntoView(el)
      propsRef.current.onMenu(el, anchorOf(el))
    }
  }

  useImperativeHandle(props.handleRef, () => ({
    focusElement(e) {
      const list = listRef.current
      if (!list) return
      const exists = e !== null && elementOrder(layout, e.row).some(x => elementKey(x) === elementKey(e))
      const btn = exists ? list.querySelector<HTMLButtonElement>(`[data-key="${elementKey(e!)}"]`) : null
      if (btn) {
        setFocus(e)
        btn.focus()
      } else if (exists) {
        pendingFocus.current = elementKey(e!)
        setFocus(e)
      } else {
        list.querySelector<HTMLButtonElement>('button[tabindex="0"]')?.focus()
      }
    },
    restoreScroll(top) {
      const el = scrollRef.current
      if (!el) return
      el.scrollTop = top
      const t = el.scrollTop
      // a restore is no user scroll: its scroll event neither re-saves the offset nor counts toward the end of the rows
      lastTop.current = t
      setScroll(s => (s.top === t ? s : { ...s, top: t }))
    },
    revealExample(example) {
      const row = firstRowOf(layout, example)
      if (row < 0) return false
      // a programmatic scroll, like a restore: it neither saves the offset nor counts as reaching the end
      scrollIntoView({ kind: 'row', row })
      if (scrollRef.current) lastTop.current = scrollRef.current.scrollTop
      return true
    },
  }), [layout])

  // After a render that brought the target row into the list, move DOM focus to it.
  useLayoutEffect(() => {
    const key = pendingFocus.current
    if (!key) return
    const btn = listRef.current?.querySelector<HTMLButtonElement>(`[data-key="${key}"]`)
    if (btn) {
      pendingFocus.current = null
      if (document.activeElement !== btn) btn.focus()
    }
  })

  const rendered: { el: SeqElement; label: string }[] = []
  if (!empty) {
    const posSet = new Set<number>()
    for (let r = firstRow; r <= lastRow; r++) posSet.add(r)
    if (current && current.row >= 0 && current.row < layout.rows.length) posSet.add(current.row)
    for (const p of [...posSet].sort((a, b) => a - b)) {
      for (const el of elementOrder(layout, p)) {
        const pinned = el.kind === 'row' && pins?.includes(layout.rows[p].entityId)
        rendered.push({ el, label: labelOf(layout, examples, el) + (pinned ? ', pinned' : '') })
      }
    }
  }
  const tabbableKey = current && rendered.some(i => elementKey(i.el) === elementKey(current))
    ? elementKey(current)
    : rendered.length > 0 ? elementKey(rendered[0].el) : null
  const selectedKey = selected ? elementKey(selected) : null

  return (
    <div className="sq-root" data-testid="sequence-root" data-dimmed={dimmed ? 'true' : 'false'}
      data-highlight={highlight ?? undefined}>
      {empty ? <div className="sq-empty">{props.emptyText}</div> : (
        <>
          {/* Visual only: the hidden list below labels each row with its entity and fields. */}
          <div className="sq-header" aria-hidden="true" data-testid="seq-header">
            <span className="sq-hcell" style={{ width: m.headerW }}>Entity</span>
            {layout.fields.map(f => (
              <span key={f} className="sq-hcell sq-hfield" style={{ width: m.fieldW }} title={f}>{f}</span>
            ))}
            {columns.more.length > 0 && (
              <span className="sq-hcell sq-hmore" title={columns.more.join(', ')}>+{columns.more.length}</span>
            )}
            <span className="sq-hcell sq-hseq">Sequence</span>
          </div>
          <div ref={scrollRef} className="sq-scroll" data-testid="sequence-scroll" data-scroll-restoration-id="sol-preview-rows"
            onScroll={e => {
              const t = e.currentTarget
              // A horizontal move (the user's, or the align scroll's own event) is no scroll toward the end of the rows,
              // and reports no offset: during a refresh it would save 0 over the offset about to be restored.
              if (t.scrollTop === lastTop.current) {
                const left = t.scrollLeft
                setScroll(s => (s.left === left ? s : { ...s, left }))
                return
              }
              lastTop.current = t.scrollTop
              userScrolled.current = true
              // a new object even when unchanged: the end-of-rows effect sees every user scroll
              setScroll({ top: t.scrollTop, left: t.scrollLeft })
              propsRef.current.onScrollTop?.(t.scrollTop)
            }}>
            <div className="sq-spacer" style={{ width, height: layout.height }}>
              <div className="sq-stage" style={{ width: stageW, height: stageH }}>
                <canvas ref={baseRef} className="sv-canvas" data-testid="sequence-canvas" aria-hidden="true"
                  data-rows={String(layout.rows.length)} data-align-x={layout.alignX ?? undefined} data-first-row={String(firstRow)} data-last-row={String(lastRow)}
                  data-marks={marks} data-tab-count={String(tabCount)}
                  onClick={e => {
                    const el = pick(e)
                    if (e.shiftKey && el?.kind === 'chip' && propsRef.current.onRun) extendRun(selected ?? current, el)
                    else select(el)
                  }}
                  onContextMenu={e => {
                    e.preventDefault()
                    const el = pick(e)
                    if (el) propsRef.current.onMenu(el, anchorOf(el))
                  }}
                  onPointerMove={e => {
                    const box = baseRef.current!.getBoundingClientRect()
                    setHover({ x: e.clientX - box.left, y: e.clientY - box.top, el: pick(e), divider: dividerTip(e) })
                  }}
                  onPointerLeave={() => setHover(null)} />
                <canvas ref={overlayRef} className="sv-canvas sv-overlay" aria-hidden="true" />
                <div ref={tipRef} id={tipId} className="sv-tip" role="tooltip" />
              </div>
            </div>
          </div>
          <ul ref={listRef} className="sv-visually-hidden" role="list" aria-label="Sequence elements"
            onFocus={() => setListFocused(true)} onBlur={() => setListFocused(false)}>
            {rendered.map(({ el, label }) => {
              const key = elementKey(el)
              return (
                <li key={key}>
                  <button type="button" data-key={key} data-row={String(el.row)} aria-label={label}
                    aria-current={key === selectedKey ? 'true' : undefined}
                    tabIndex={key === tabbableKey ? 0 : -1}
                    onFocus={() => { if (!current || elementKey(current) !== key) setFocus(el) }}
                    aria-describedby={runKeys.has(key) ? `${tipId}-run` : undefined}
                    onClick={e => { if (e.shiftKey && el.kind === 'chip' && propsRef.current.onRun) extendRun(selected, el); else select(el) }}
                    onKeyDown={ev => onItemKeyDown(ev, el)}
                    onContextMenu={ev => {
                      // The browser's own menu would open over ours (the Windows Menu key, assistive tech).
                      ev.preventDefault()
                      propsRef.current.onMenu(el, anchorOf(el))
                    }}>
                    {label}
                  </button>
                </li>
              )
            })}
          </ul>
          <span id={`${tipId}-run`} hidden>in the selected run</span>
        </>
      )}
    </div>
  )
}

const rowFor = (layout: SequenceLayout, e: SeqElement): LaidRow | undefined => layout.rows[e.row]

/** Width kept right of the widest row for its "+k more pieces" mark. */
const MORE_W = 120
const moreText = (k: number) => `+${k} more ${k === 1 ? 'piece' : 'pieces'}`

/** A row's label: the entity, in rows mode its piece (of the engine's count, cut ones included), then its shown fields. */
function rowLabel(layout: SequenceLayout, examples: SolSequenceExample[], row: LaidRow): string {
  let label = `entity ${row.entityId}`
  if (row.piece !== null) {
    const ex = examples[row.example]
    const n = Math.max(1, ex?.pieces?.length ?? 0) + (ex?.piecesCut ?? 0)
    label += `, piece ${row.piece + 1} of ${n}`
  }
  for (const f of layout.fields) {
    if (row.fields[f] !== undefined) label += `, ${f} ${fieldText(row.fields[f])}`
  }
  if (row.more > 0) label += `, ${moreText(row.more)}`
  return label
}

/** Room on either side of a tab's label. */
const TAB_PAD = 5

/**
 * Markers mode: a tag gets a 2 px line in its colour (joined across the chip gap to the previous bar of the same tag)
 * and, when it starts a run, a tab filled with the line's colour, standing on the line's start with the label in it; anything else a 1 px hairline in the grid
 * colour. Barcode: no tabs. The bar's rectangle (its hit area) is unchanged.
 */
function drawMarker(ctx: CanvasRenderingContext2D, b: LaidBar, x: number, y0: number, m: SeqMetrics, colors: StreamColors,
  mono: string, dpr: number) {
  const lineY = y0 + m.chipTop - 3
  if (!b.tag) {
    ctx.fillStyle = colors.grid
    ctx.fillRect(snap(x, dpr), snap(lineY + 1, dpr), snap(b.w, dpr), 1)
    return
  }
  const from = b.joinPrev ? x - m.chipGap : x
  ctx.fillStyle = b.colour.strong
  ctx.fillRect(snap(from, dpr), snap(lineY, dpr), snap(x + b.w - from, dpr), 2)
  if (b.tab && m.labels) {
    ctx.font = `bold 9px ${mono}`
    const text = fit(ctx, b.label, b.w - 2 * TAB_PAD)
    const top = snap(y0 + m.barTop, dpr)
    const line = snap(lineY, dpr)
    // down over the line, so that no seam shows between the two
    ctx.beginPath()
    ctx.roundRect(snap(x, dpr), top, snap(ctx.measureText(text).width + 2 * TAB_PAD, dpr), line + 2 - top, [3, 3, 0, 0])
    ctx.fill()
    ctx.fillStyle = inkFor(b.colour.strong, colors.bg)
    ctx.fillText(text, x + TAB_PAD, (top + line) / 2 + 1)
  }
}

function labelOf(layout: SequenceLayout, examples: SolSequenceExample[], e: SeqElement): string {
  const row = rowFor(layout, e)
  if (!row) return ''
  if (e.kind === 'row') return rowLabel(layout, examples, row)
  const key = elementKey(e)
  if (e.kind === 'bar') return row.bars.find(b => elementKey(b.el) === key)?.ariaLabel ?? ''
  return row.chips.find(c => elementKey(c.el) === key)?.ariaLabel ?? ''
}

function tipOf(layout: SequenceLayout, examples: SolSequenceExample[], e: SeqElement): string | null {
  const row = rowFor(layout, e)
  if (!row) return null
  if (e.kind === 'row') return rowLabel(layout, examples, row)
  const key = elementKey(e)
  if (e.kind === 'bar') return row.bars.find(b => elementKey(b.el) === key)?.ariaLabel ?? null
  return row.chips.find(c => elementKey(c.el) === key)?.tip ?? null
}
