// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: a square sunburst of a sequence tree reusing SequenceCanvas's resize/DPR handling, theme reads and
// hidden-list keyboard pattern; arcs are hit-tested on the canvas and mirrored by a visually hidden tree for assistive technology.
import { useEffect, useImperativeHandle, useLayoutEffect, useMemo, useRef, useState, type Ref } from 'react'
import type { SolSunburstNode } from '../../api/client'
import { SOL_NEUTRAL, SOL_SUFFIX_GREY, type SolTagColor } from '../sol-colors'
import { compactDuration, FADED_ALPHA, readStreamColors, type Size, type StreamColors } from './streamDraw'
import { AXIS_H, AXIS_W, LABEL_MIN_H, MAX_COLUMNS, cellRect, fitLabel, hitCell, layoutTree } from './pathsTree'
import { btnActive } from '../sol-editor/buttonStyles'
import {
  MAX_RINGS, afterTag, arcFill, inkFor, radialLabelRoom, findPath, hitArc, layoutSunburst, moveArc, nodeLabel, nodesOfStep, revealNode, type SunArc,
  type SunColourMode,
} from './sunburstLayout'
import type { StepHighlight } from './sequenceLayout'

export interface SunburstCanvasProps {
  root: SolSunburstNode
  tagColors: Record<string, SolTagColor>
  /** Pending autoquery or a stale error: drawn faded, exposed as `data-dimmed`. */
  dimmed: boolean
  selected: number | null
  onSelect(id: number | null): void
  /** The node drawn at the centre (zoom). */
  focus: number
  onFocus(id: number): void
  /** Right-click, Enter, Shift+F10 or the ContextMenu key; `anchor` in client coordinates. */
  onMenu(nodeId: number, anchor: DOMRect): void
  emptyText: string
  handleRef?: Ref<{ focusNode(id: number | null): void }>
  /** `tree`: the sideways paths chart; `radial` (default): the sunburst. */
  chart?: PathsChart
  onChart?(c: PathsChart): void
  /** A step of the sequence model: the other nodes are drawn faded, unless a hovered path is shown. */
  highlight?: StepHighlight | null
}

export type PathsChart = 'tree' | 'radial'
const CHARTS: { id: PathsChart; label: string }[] = [{ id: 'tree', label: 'Tree' }, { id: 'radial', label: 'Radial' }]
/** Height kept free for the tree's horizontal scrollbar when it is wider than the panel. */
const SCROLLBAR_H = 14


const MAX_DIAMETER = 640
const NAV_KEYS = new Set(['ArrowLeft', 'ArrowRight', 'ArrowUp', 'ArrowDown', 'Home', 'End'])
type NavKey = 'ArrowLeft' | 'ArrowRight' | 'ArrowUp' | 'ArrowDown' | 'Home' | 'End'

const readMono = () => getComputedStyle(document.documentElement).getPropertyValue('--font-mono').trim() || 'ui-monospace, monospace'

function toDomRect(x: number, y: number, w: number, h: number): DOMRect {
  if (typeof DOMRect === 'function') return new DOMRect(x, y, w, h)
  return { x, y, width: w, height: h, left: x, top: y, right: x + w, bottom: y + h, toJSON: () => ({}) } as DOMRect
}

const plural = (n: number) => (n === 1 ? 'sequence' : 'sequences')

export function SunburstCanvas(props: SunburstCanvasProps) {
  const { root, tagColors, dimmed, selected, focus, highlight = null } = props
  const chart: PathsChart = props.chart ?? 'radial'
  const stageRef = useRef<HTMLDivElement>(null)
  const canvasRef = useRef<HTMLCanvasElement>(null)
  const scrollRef = useRef<HTMLDivElement>(null)
  const listRef = useRef<HTMLUListElement>(null)
  const [size, setSize] = useState<Size>({ w: 0, h: 0, dpr: 1 })
  const [theme, setTheme] = useState<{ colors: StreamColors; mono: string }>(() => ({ colors: readStreamColors(), mono: readMono() }))
  const [chosenMode, setMode] = useState<SunColourMode>('tag')
  const tagNames = Object.keys(tagColors)
  // Chance of reaching needs a tag to aim at: with none, fall back to colouring by tag.
  const mode: SunColourMode = chosenMode === 'reach' && tagNames.length === 0 ? 'tag' : chosenMode
  const [target, setTarget] = useState<string | null>(null)
  const [hoverId, setHoverId] = useState<number | null>(null)
  const [listFocusId, setListFocusId] = useState<number | null>(null)
  const [listFocused, setListFocused] = useState(false)
  const pendingFocus = useRef<number | null>(null)
  const propsRef = useRef(props)
  propsRef.current = props
  const empty = root.count <= 0 || root.children.length === 0

  const diameter = Math.max(0, Math.min(size.w, size.h > 0 ? size.h : size.w, MAX_DIAMETER))
  const radius = diameter / 2
  const radial = useMemo(() => layoutSunburst(root, focus, radius), [root, focus, radius])
  const treeW = Math.max(0, size.w)
  const treeWide = useMemo(() => layoutTree(root, focus, treeW, size.h).width > treeW, [root, focus, treeW, size.h])
  const tree = useMemo(() => layoutTree(root, focus, treeW, Math.max(0, size.h - (treeWide ? SCROLLBAR_H : 0))),
    [root, focus, treeW, size.h, treeWide])
  /** What the keyboard, menus and the hidden list work on: the arcs of the chart shown. */
  const layout: { centre: SolSunburstNode; arcs: SunArc[] } = chart === 'tree' ? tree : radial
  const focusAfterTag = useMemo(() => afterTag(root, focus), [root, focus])
  const lit = useMemo(() => (highlight === null ? null : nodesOfStep(root, highlight)), [root, highlight])
  const effTarget = target && tagColors[target] ? target : (tagNames[0] ?? null)

  // SequenceCanvas: size follows the container; backing store in device pixels; a DPR change re-measures.
  useEffect(() => {
    const el = stageRef.current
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

  // Ids that no longer exist in a new tree are dropped.
  useEffect(() => {
    if (selected !== null && findPath(root, selected) === null) propsRef.current.onSelect(null)
    if (focus !== root.id && findPath(root, focus) === null) propsRef.current.onFocus(0)
  }, [root, selected, focus])

  const hoverArc = layout.arcs.find(a => a.node.id === hoverId) ?? null
  const selectedArc = layout.arcs.find(a => a.node.id === selected) ?? null
  const focusedArc = listFocused ? layout.arcs.find(a => a.node.id === listFocusId) ?? null : null

  // ---- drawing ------------------------------------------------------------------------------------
  const fillOf = (arc: SunArc) => arcFill(arc, mode, tagColors, theme.colors.palette, effTarget, focusAfterTag)
  /** Bar text: dark on light fills (gap wash, suffix grey), white on strong ones. */
  const inkOn = (arc: SunArc) => inkFor(fillOf(arc), theme.colors.text)
  const suffixCount = layout.arcs.filter(a => fillOf(a) === SOL_SUFFIX_GREY).length
  const canvasW = chart === 'tree' ? tree.width : diameter
  const canvasH = chart === 'tree' ? tree.height : diameter

  useEffect(() => {
    const c = canvasRef.current
    if (!c) return
    c.width = Math.round(canvasW * size.dpr)
    c.height = Math.round(canvasH * size.dpr)
    const ctx = c.getContext('2d')
    if (!ctx || canvasW === 0 || canvasH === 0) return
    ctx.setTransform(size.dpr, 0, 0, size.dpr, 0, 0)
    const { colors, mono } = theme
    const base = dimmed ? FADED_ALPHA : 1
    ctx.clearRect(0, 0, canvasW, canvasH)
    const hotPath = hoverArc ? new Set(hoverArc.path) : null
    const isFaded = (arc: SunArc) => (hotPath ? !hotPath.has(arc.node) : lit !== null && !lit.has(arc.node.id))
    const alphaOf = (arc: SunArc) => (isFaded(arc) ? FADED_ALPHA : 1) * base
    ctx.textBaseline = 'middle'

    if (chart === 'tree') {
      const label = (text: string, x: number, y: number, maxW: number) => {
        const t = fitLabel(text, maxW, s => ctx.measureText(s).width)
        if (t) ctx.fillText(t, x, y)
      }
      // step axis: the focus column, then 1 … columns
      ctx.font = `10px ${mono}`
      ctx.fillStyle = colors.muted
      ctx.textAlign = 'center'
      const focusName = layout.centre.id === root.id ? 'START' : layout.centre.name
      for (let col = 0; col <= tree.columns; col++) {
        label(col === 0 ? focusName : String(col), AXIS_W + col * tree.colW + tree.colW / 2, AXIS_H / 2, tree.colW - 8)
      }
      // count axis: the focus count at the top, 0 at the bottom
      ctx.textAlign = 'right'
      ctx.fillText(String(layout.centre.count), AXIS_W - 4, AXIS_H + 6)
      ctx.fillText('0', AXIS_W - 4, tree.height - 6)
      ctx.strokeStyle = colors.grid
      ctx.lineWidth = 1
      ctx.beginPath()
      ctx.moveTo(AXIS_W - 0.5, AXIS_H)
      ctx.lineTo(AXIS_W - 0.5, tree.height)
      ctx.stroke()
      // the focus column
      ctx.globalAlpha = base
      ctx.fillStyle = colors.surface
      ctx.fillRect(AXIS_W, AXIS_H, tree.colW - 1, tree.height - AXIS_H - 1)
      ctx.strokeStyle = colors.grid
      ctx.strokeRect(AXIS_W + 0.5, AXIS_H + 0.5, tree.colW - 2, tree.height - AXIS_H - 2)
      ctx.globalAlpha = 1
      ctx.fillStyle = colors.text
      ctx.textAlign = 'left'
      ctx.font = `600 11px ${mono}`
      label(focusName, AXIS_W + 4, AXIS_H + 10, tree.colW - 8)
      ctx.font = `11px ${mono}`
      for (const arc of tree.arcs) {
        const r = cellRect(tree, arc)
        ctx.globalAlpha = alphaOf(arc)
        ctx.fillStyle = fillOf(arc)
        // every bar the layout keeps is visible, so a selected thin one can be seen
        ctx.fillRect(r.x, r.y, r.w, Math.max(1, r.h))
        if (r.h >= LABEL_MIN_H) {
          ctx.fillStyle = inkOn(arc)
          label(arc.node.name, r.x + 4, r.y + Math.min(r.h / 2, 10), r.w - 8)
        }
      }
      ctx.globalAlpha = 1
      const outline = (arc: SunArc | null, dash: number[]) => {
        if (!arc) return
        const r = cellRect(tree, arc)
        ctx.strokeStyle = colors.accent
        ctx.lineWidth = 2
        ctx.setLineDash(dash)
        ctx.strokeRect(r.x + 1, r.y + 1, Math.max(0, r.w - 2), Math.max(0, r.h - 2))
        ctx.setLineDash([])
      }
      outline(selectedArc, [])
      outline(focusedArc, [4, 2])
      return
    }

    ctx.save()
    ctx.translate(radius, radius)
    const sector = (arc: SunArc) => {
      ctx.beginPath()
      ctx.arc(0, 0, arc.r1, arc.a0 - Math.PI / 2, arc.a1 - Math.PI / 2)
      ctx.arc(0, 0, arc.r0, arc.a1 - Math.PI / 2, arc.a0 - Math.PI / 2, true)
      ctx.closePath()
    }
    ctx.font = `10px ${mono}`
    ctx.textAlign = 'center'
    for (const arc of radial.arcs) {
      ctx.globalAlpha = alphaOf(arc)
      sector(arc)
      ctx.fillStyle = fillOf(arc)
      ctx.fill()
      ctx.strokeStyle = colors.bg
      ctx.lineWidth = 1
      ctx.stroke()
      // a horizontal label at the centroid, when the arc holds it
      const mid = (arc.r0 + arc.r1) / 2
      const room = radialLabelRoom(arc)
      if (room > 0) {
        const t = fitLabel(arc.node.name, room, s => ctx.measureText(s).width)
        if (t) {
          const th = (arc.a0 + arc.a1) / 2
          ctx.fillStyle = inkOn(arc)
          ctx.fillText(t, mid * Math.sin(th), -mid * Math.cos(th))
        }
      }
    }
    ctx.globalAlpha = 1
    const ring = (arc: SunArc | null, colour: string, width: number, dash: number[]) => {
      if (!arc) return
      sector(arc)
      ctx.strokeStyle = colour
      ctx.lineWidth = width
      ctx.setLineDash(dash)
      ctx.stroke()
      ctx.setLineDash([])
    }
    ring(selectedArc, colors.accent, 2, [])
    ring(focusedArc, colors.accent, 2, [4, 2])
    // The centre: the zoomed node, or the whole tree.
    ctx.beginPath()
    ctx.arc(0, 0, radius * 0.16, 0, Math.PI * 2)
    ctx.fillStyle = colors.surface
    ctx.globalAlpha = base
    ctx.fill()
    ctx.strokeStyle = colors.grid
    ctx.stroke()
    ctx.globalAlpha = 1
    ctx.fillStyle = colors.text
    ctx.font = `600 11px ${mono}`
    ctx.textAlign = 'center'
    ctx.fillText(String(layout.centre.count), 0, 0)
    ctx.restore()
  }, [chart, tree, radial, layout, root, mode, effTarget, tagColors, theme, size.dpr, canvasW, canvasH, radius, dimmed,
    hoverArc, selectedArc, focusedArc, focusAfterTag, lit])

  // A selected node the newly shown chart can't draw at this zoom is revealed (the tree draws more levels).
  const shownChart = useRef(chart)
  useEffect(() => {
    if (shownChart.current === chart) return
    shownChart.current = chart
    if (selected === null) return
    const r = revealNode(root, selected, focus, chart === 'tree' ? MAX_COLUMNS : MAX_RINGS)
    if (r.focus !== focus) propsRef.current.onFocus(r.focus)
    // a node neither chart can draw falls back to its nearest drawable ancestor
    if (r.node !== selected) propsRef.current.onSelect(r.node)
  }, [chart, root, selected, focus])

  // The tree scrolls sideways: keep the selected (or keyboard-focused) bar in view.
  const inViewId = focusedArc?.node.id ?? selectedArc?.node.id ?? null
  useLayoutEffect(() => {
    if (chart !== 'tree' || inViewId === null) return
    const sc = scrollRef.current
    const arc = tree.arcs.find(a => a.node.id === inViewId)
    if (!sc || !arc) return
    const r = cellRect(tree, arc)
    const vw = sc.clientWidth || size.w
    if (r.x + r.w > sc.scrollLeft + vw) sc.scrollLeft = r.x + r.w - vw
    else if (r.x < sc.scrollLeft) sc.scrollLeft = r.x
  }, [chart, tree, inViewId, size.w])

  // ---- pointer ------------------------------------------------------------------------------------
  const pick = (e: { clientX: number; clientY: number }): SunArc | 'centre' | null => {
    if (chart === 'tree') {
      // content coordinates: the scroller's box plus how far it is scrolled
      const sc = scrollRef.current!
      const box = sc.getBoundingClientRect()
      return hitCell(tree, e.clientX - box.left + sc.scrollLeft, e.clientY - box.top + sc.scrollTop)
    }
    const box = canvasRef.current!.getBoundingClientRect()
    return hitArc(radial, e.clientX - box.left - box.width / 2, e.clientY - box.top - box.height / 2)
  }

  const zoomOut = () => {
    if (layout.centre.id === root.id) return
    const path = findPath(root, layout.centre.id) ?? []
    propsRef.current.onFocus(path.length >= 2 ? path[path.length - 2].id : root.id)
  }

  const centroid = (arc: SunArc): DOMRect => {
    if (chart === 'tree') {
      const sc = scrollRef.current
      const sbox = sc?.getBoundingClientRect()
      const r = cellRect(tree, arc)
      return toDomRect((sbox?.left ?? 0) + r.x + r.w / 2 - (sc?.scrollLeft ?? 0), (sbox?.top ?? 0) + r.y + r.h / 2, 1, 1)
    }
    const box = canvasRef.current?.getBoundingClientRect()
    const th = (arc.a0 + arc.a1) / 2
    const r = (arc.r0 + arc.r1) / 2
    const cx = (box?.left ?? 0) + (box?.width ?? 0) / 2
    const cy = (box?.top ?? 0) + (box?.height ?? 0) / 2
    return toDomRect(cx + r * Math.sin(th), cy - r * Math.cos(th), 1, 1)
  }

  // ---- keyboard: the hidden tree ----------------------------------------------------------------
  const tabbableId = layout.arcs.some(a => a.node.id === listFocusId) ? listFocusId
    : selectedArc ? selectedArc.node.id : layout.arcs[0]?.node.id ?? null

  const onItemKeyDown = (ev: React.KeyboardEvent<HTMLLIElement>, arc: SunArc) => {
    if (NAV_KEYS.has(ev.key)) {
      ev.preventDefault()
      const next = moveArc(layout, arc.node.id, ev.key as NavKey)
      if (next !== layout.centre.id && layout.arcs.some(a => a.node.id === next)) {
        pendingFocus.current = next
        setListFocusId(next)
      }
    } else if (ev.key === 'Enter' || ev.key === 'ContextMenu' || (ev.key === 'F10' && ev.shiftKey)) {
      ev.preventDefault()
      propsRef.current.onMenu(arc.node.id, centroid(arc))
    } else if (ev.key === ' ') {
      ev.preventDefault()
      propsRef.current.onSelect(arc.node.id)
    } else if (ev.key === '+' || ev.key === '=') {
      ev.preventDefault()
      if (arc.node.children.length > 0) propsRef.current.onFocus(arc.node.id)
    } else if (ev.key === '-') {
      ev.preventDefault()
      zoomOut()
    }
  }

  useImperativeHandle(props.handleRef, () => ({
    focusNode(id) {
      const list = listRef.current
      if (!list) return
      const item = id === null ? null : list.querySelector<HTMLElement>(`[data-id="${id}"]`)
      if (item) {
        setListFocusId(id)
        item.focus()
      } else if (id !== null && findPath(root, id) !== null) {
        pendingFocus.current = id
        setListFocusId(id)
      } else {
        list.querySelector<HTMLElement>('[tabindex="0"]')?.focus()
      }
    },
  }), [root])

  useLayoutEffect(() => {
    const id = pendingFocus.current
    if (id === null) return
    const item = listRef.current?.querySelector<HTMLElement>(`[data-id="${id}"]`)
    if (item) {
      pendingFocus.current = null
      if (document.activeElement !== item) item.focus()
    }
  })

  // ---- breadcrumb -------------------------------------------------------------------------------
  // `arc.path` is relative to the zoom focus; the crumb always runs from the root.
  const crumbPath = hoverArc ? findPath(root, hoverArc.node.id) : selected !== null ? findPath(root, selected) : null
  const crumbNode = crumbPath ? (crumbPath.length ? crumbPath[crumbPath.length - 1] : root) : null
  const share = crumbNode && root.count > 0 ? Math.round(crumbNode.count / root.count * 100) : 0

  return (
    <div className="sb-root" data-testid="sunburst-root" data-dimmed={dimmed ? 'true' : 'false'}
      data-highlight={highlight ?? undefined}>
      {empty ? <div className="sq-empty">{props.emptyText}</div> : (
        <>
          <div className="sb-toolbar">
            <div role="group" aria-label="Chart" className="sb-charts">
              {CHARTS.map(c => (
                <button key={c.id} type="button" aria-pressed={c.id === chart} style={btnActive(c.id === chart)}
                  onClick={() => { if (c.id !== chart) propsRef.current.onChart?.(c.id) }}>{c.label}</button>
              ))}
            </div>
            <label className="sb-field">Colour by
              <select value={mode} onChange={e => setMode(e.target.value as SunColourMode)}>
                <option value="tag">Tag</option>
                <option value="event">Event</option>
                <option value="reach" disabled={tagNames.length === 0}>Chance of reaching…</option>
              </select>
            </label>
            {mode === 'reach' && (
              <label className="sb-field">Target tag
                <select value={effTarget ?? ''} onChange={e => setTarget(e.target.value)}>
                  {tagNames.map(t => <option key={t} value={t}>{t}</option>)}
                </select>
              </label>
            )}
          </div>
          <div className="sb-breadcrumb" data-testid="sunburst-breadcrumb" aria-live="polite">
            {crumbNode && crumbPath && (
              <>
                <span className="sb-chips">
                  {crumbPath.map(n => <span key={n.id} className="sb-chip">{n.name}</span>)}
                </span>
                <span className="sb-stat">{crumbNode.count} {plural(crumbNode.count)} · {share}% of {root.count}</span>
                {crumbNode.count > 0 && (
                  <span className="sb-stat">
                    recorded {compactDuration(crumbNode.originalMsSum / crumbNode.count)}
                    {crumbNode.replayedMsSum !== null && ` → replayed ${compactDuration(crumbNode.replayedMsSum / crumbNode.count)}`}
                  </span>
                )}
              </>
            )}
          </div>
          <div ref={stageRef} className="sb-stage">
            {chart === 'tree' ? (
              <div ref={scrollRef} className="sb-tree-scroll" data-testid="paths-tree-scroll">
                <canvas ref={canvasRef} className="sv-canvas sb-canvas" data-testid="paths-tree-canvas" aria-hidden="true"
                  data-suffix-count={suffixCount} style={{ width: canvasW, height: canvasH }}
                  onClick={e => {
                    const hit = pick(e)
                    if (hit === 'centre') zoomOut()
                    else propsRef.current.onSelect(hit ? hit.node.id : null)
                  }}
                  onDoubleClick={e => {
                    const hit = pick(e)
                    if (hit && hit !== 'centre') propsRef.current.onFocus(hit.node.id)
                  }}
                  onContextMenu={e => {
                    e.preventDefault()
                    const hit = pick(e)
                    if (hit && hit !== 'centre') propsRef.current.onMenu(hit.node.id, centroid(hit))
                  }}
                  onPointerMove={e => {
                    const hit = pick(e)
                    setHoverId(hit && hit !== 'centre' ? hit.node.id : null)
                  }}
                  onPointerLeave={() => setHoverId(null)} />
              </div>
            ) : (
              <canvas ref={canvasRef} className="sv-canvas sb-canvas" data-testid="sunburst-canvas" aria-hidden="true"
                data-suffix-count={suffixCount} style={{ width: diameter, height: diameter }}
              onClick={e => {
                const hit = pick(e)
                if (hit === 'centre') zoomOut()
                else propsRef.current.onSelect(hit ? hit.node.id : null)
              }}
              onDoubleClick={e => {
                const hit = pick(e)
                if (hit && hit !== 'centre') propsRef.current.onFocus(hit.node.id)
              }}
              onContextMenu={e => {
                e.preventDefault()
                const hit = pick(e)
                if (hit && hit !== 'centre') propsRef.current.onMenu(hit.node.id, centroid(hit))
              }}
              onPointerMove={e => {
                const hit = pick(e)
                setHoverId(hit && hit !== 'centre' ? hit.node.id : null)
              }}
              onPointerLeave={() => setHoverId(null)} />
            )}
          </div>
          <div className="sb-legend">
            {mode === 'reach' && effTarget ? (
              <span className="sb-ramp" aria-label={`Chance of reaching ${effTarget}`}>
                <span>0%</span>
                <span className="sb-ramp-bar"
                  style={{ background: `linear-gradient(to right, ${SOL_NEUTRAL.wash}, ${tagColors[effTarget].strong})` }} />
                <span>100%</span>
              </span>
            ) : mode === 'tag' ? tagNames.map(t => (
              <span key={t} className="sb-legend-item">
                <span className="sb-swatch" style={{ background: t === 'SUFFIX' ? SOL_SUFFIX_GREY : tagColors[t].strong }} />{t}
              </span>
            )) : null}
          </div>
          <ul ref={listRef} className="sv-visually-hidden" role="tree" aria-label="Sequence tree"
            onFocus={() => setListFocused(true)} onBlur={() => setListFocused(false)}>
            {layout.arcs.map(arc => {
              const id = arc.node.id
              return (
                <li key={id} role="treeitem" data-id={id} aria-level={arc.depth}
                  aria-label={nodeLabel(arc.node, root.count)}
                  aria-selected={id === selected}
                  tabIndex={id === tabbableId ? 0 : -1}
                  onFocus={() => setListFocusId(id)}
                  onClick={() => propsRef.current.onSelect(id)}
                  onKeyDown={ev => onItemKeyDown(ev, arc)}
                  onContextMenu={ev => {
                    ev.preventDefault()
                    propsRef.current.onMenu(id, centroid(arc))
                  }}>
                  {nodeLabel(arc.node, root.count)}
                </li>
              )
            })}
          </ul>
        </>
      )}
    </div>
  )
}
