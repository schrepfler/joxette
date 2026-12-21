// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: an ordinal sequence view (one row per entity, equal-width event chips under segment bars) reusing
// StreamCanvas's resize/DPR handling, overlay, tooltip and theme reads; only the viewport is drawn, and a hidden list
// mirrors the visible elements for the keyboard and assistive technology.
import { useCallback, useEffect, useId, useImperativeHandle, useLayoutEffect, useMemo, useRef, useState, type Ref } from 'react'
import type { SolSequenceExample } from '../../api/client'
import type { SolTagColor } from '../sol-colors'
import {
  BARCODE_METRICS, CHIP_METRICS, CONTEXT, elementKey, elementOrder, hitTest, layoutSequences, moveFocus, rectOf, remapRow,
  rowHeaderW, type LaidRow, type LayoutMode, type SeqEdge, type SeqElement, type SeqMetrics, type SeqView, type SequenceLayout,
} from './sequenceLayout'
import { FADED_ALPHA, readStreamColors, snap, type Size, type StreamColors } from './streamDraw'

export interface SequenceCanvasProps {
  examples: SolSequenceExample[]
  tagColors: Record<string, SolTagColor>
  folded: ReadonlySet<number>
  /** Pending autoquery or a stale error: drawn faded, exposed as `data-dimmed`. */
  dimmed: boolean
  selected: SeqElement | null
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
  /** A pattern element: chips and bars of other segments are drawn faded. */
  highlight?: number | null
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
  /** Edge folds the user opened (in every row). */
  openEdges?: ReadonlySet<SeqEdge>
}

/** Chips of context left of the align column after the initial scroll in `align`. */
const ALIGN_LEAD_CHIPS = 3

export interface SequenceCanvasHandle {
  /** Focuses `e`'s list item when it still exists, else the list's tabbable item. */
  focusElement(e: SeqElement | null): void
  /** Scrolls the rows to `top` (a saved offset). */
  restoreScroll(top: number): void
}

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
  const { examples, tagColors, folded, dimmed, selected, view, density, rows, highlight, mode = 'full', openEdges } = props
  const layout = useMemo(
    () => layoutSequences(examples, tagColors, folded, {
      view, rows, metrics: density === 'barcode' ? BARCODE_METRICS : CHIP_METRICS, mode, openEdges,
    }),
    [examples, tagColors, folded, view, density, rows, mode, openEdges])
  const m = layout.metrics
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
  const [hover, setHover] = useState<{ x: number; y: number; el: SeqElement | null } | null>(null)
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

  const stageW = Math.min(size.w, layout.width)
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
    const dpr = size.dpr
    ctx.globalAlpha = 1
    ctx.fillStyle = colors.bg
    ctx.fillRect(0, 0, stageW, stageH)
    ctx.globalAlpha = dimmed ? FADED_ALPHA : 1
    ctx.textBaseline = 'middle'
    const left = scroll.left
    const base = dimmed ? FADED_ALPHA : 1
    const elementOf = (row: LaidRow, segment: number) => examples[row.example]?.segments[segment]?.element ?? null
    const alphaFor = (row: LaidRow, el: SeqElement, removed: boolean) => {
      if (removed) return FADED_ALPHA * base
      if (typeof highlight !== 'number' || (el.kind !== 'bar' && el.kind !== 'chip' && el.kind !== 'fold')) return base
      return elementOf(row, el.segment) === highlight ? base : FADED_ALPHA * base
    }
    for (let r = firstRow; r <= lastRow; r++) {
      const row = layout.rows[r]
      const y0 = row.y - scroll.top
      ctx.save()
      ctx.beginPath()
      ctx.rect(hw, 0, stageW - hw, stageH)
      ctx.clip()
      ctx.font = `600 10px ${mono}`
      for (const b of row.bars) {
        const x = b.x - left
        if (x + b.w < hw || x > stageW) continue
        ctx.globalAlpha = alphaFor(row, b.el, false)
        ctx.fillStyle = b.colour.strong
        ctx.fillRect(snap(x, dpr), snap(y0 + m.barTop, dpr), snap(b.w, dpr), m.barH)
        if (m.labels) {
          ctx.fillStyle = colors.bg
          ctx.fillText(fit(ctx, b.label, b.w - 6), x + 3, y0 + m.barTop + m.barH / 2)
        }
      }
      ctx.font = `10px ${mono}`
      for (const c of row.chips) {
        const x = c.x - left
        if (x + c.w < hw || x > stageW) continue
        const fold = c.el.kind === 'fold'
        ctx.globalAlpha = alphaFor(row, c.el, c.removed)
        ctx.fillStyle = m.labels ? c.colour.wash : c.colour.strong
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
      ctx.restore()
      // The header column stays put while the chips scroll under it.
      ctx.globalAlpha = base
      if (m.labels) {
        ctx.fillStyle = colors.muted
        ctx.font = `11px ${mono}`
        ctx.fillText(fit(ctx, row.entityId, m.headerW - 12), 6, y0 + m.chipTop + m.chipH / 2)
      } else {
        ctx.fillStyle = colors.muted
        ctx.font = `9px ${mono}`
        ctx.fillText(fit(ctx, row.entityId, m.headerW - 12), 6, y0 + m.rowH / 2)
      }
      ctx.fillStyle = colors.grid
      ctx.fillRect(0, snap(y0 + m.rowH - 1, dpr), stageW, 1)
    }
    ctx.globalAlpha = 1
  }, [layout, m, hw, examples, highlight, scroll, size.dpr, stageW, stageH, theme, dimmed, firstRow, lastRow])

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
      if (selected) outline(selected, colors.accent, 2, [])
      if (listFocused && current) outline(current, colors.accent, 2, [4, 2])
      octx.setLineDash([])
    }
    const tip = tipRef.current
    if (!tip) return
    const text = hover?.el ? tipOf(layout, hover.el) : null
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
  }, [hover, selected, current, listFocused, layout, viewRect, theme, stageW, stageH])

  // ---- pointer -----------------------------------------------------------------------------------
  const pick = (e: { clientX: number; clientY: number }): SeqElement | null => {
    const box = baseRef.current!.getBoundingClientRect()
    const vx = e.clientX - box.left
    const vy = e.clientY - box.top
    const el = scrollRef.current
    const x = vx < hw ? vx : vx + (el?.scrollLeft ?? 0)
    return hitTest(layout, x, vy + (el?.scrollTop ?? 0))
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
    if (NAV_KEYS.has(ev.key)) {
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
      for (const el of elementOrder(layout, p)) rendered.push({ el, label: labelOf(layout, el) })
    }
  }
  const tabbableKey = current && rendered.some(i => elementKey(i.el) === elementKey(current))
    ? elementKey(current)
    : rendered.length > 0 ? elementKey(rendered[0].el) : null
  const selectedKey = selected ? elementKey(selected) : null

  return (
    <div className="sq-root" data-testid="sequence-root" data-dimmed={dimmed ? 'true' : 'false'}
      data-highlight={typeof highlight === 'number' ? String(highlight) : undefined}>
      {empty ? <div className="sq-empty">{props.emptyText}</div> : (
        <>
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
            <div className="sq-spacer" style={{ width: layout.width, height: layout.height }}>
              <div className="sq-stage" style={{ width: stageW, height: stageH }}>
                <canvas ref={baseRef} className="sv-canvas" data-testid="sequence-canvas" aria-hidden="true"
                  data-rows={String(layout.rows.length)} data-align-x={layout.alignX ?? undefined} data-first-row={String(firstRow)} data-last-row={String(lastRow)}
                  onClick={e => propsRef.current.onSelect(pick(e))}
                  onContextMenu={e => {
                    e.preventDefault()
                    const el = pick(e)
                    if (el) propsRef.current.onMenu(el, anchorOf(el))
                  }}
                  onPointerMove={e => {
                    const box = baseRef.current!.getBoundingClientRect()
                    setHover({ x: e.clientX - box.left, y: e.clientY - box.top, el: pick(e) })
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
                    onClick={() => propsRef.current.onSelect(el)}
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
        </>
      )}
    </div>
  )
}

const rowFor = (layout: SequenceLayout, e: SeqElement): LaidRow | undefined => layout.rows[e.row]

function labelOf(layout: SequenceLayout, e: SeqElement): string {
  const row = rowFor(layout, e)
  if (!row) return ''
  if (e.kind === 'row') return `entity ${row.entityId}`
  const key = elementKey(e)
  if (e.kind === 'bar') return row.bars.find(b => elementKey(b.el) === key)?.ariaLabel ?? ''
  return row.chips.find(c => elementKey(c.el) === key)?.ariaLabel ?? ''
}

function tipOf(layout: SequenceLayout, e: SeqElement): string | null {
  const row = rowFor(layout, e)
  if (!row) return null
  if (e.kind === 'row') return `entity ${row.entityId}`
  const key = elementKey(e)
  if (e.kind === 'bar') return row.bars.find(b => elementKey(b.el) === key)?.ariaLabel ?? null
  return row.chips.find(c => elementKey(c.el) === key)?.tip ?? null
}
