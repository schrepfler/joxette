// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React lane gutter; pragmatic-drag-and-drop reorder; hide button; recorder status and per-lane errors;
// Alt-drag a lane out into a new timeline.
import { useEffect, useRef, useState } from 'react'
import { draggable, dropTargetForElements } from '@atlaskit/pragmatic-drag-and-drop/adapter/element-adapter'
import { pointerOutsideOfPreview } from '@atlaskit/pragmatic-drag-and-drop/element/pointer-outside-of-preview'
import { setCustomNativeDragPreview } from '@atlaskit/pragmatic-drag-and-drop/element/set-custom-native-drag-preview'
import { attachClosestEdge } from '@atlaskit/pragmatic-drag-and-drop-hitbox/closest-edge/attach-closest-edge'
import { extractClosestEdge } from '@atlaskit/pragmatic-drag-and-drop-hitbox/closest-edge/extract-closest-edge'
import type { Edge } from '@atlaskit/pragmatic-drag-and-drop-hitbox/types'
import type { LaneDimension, LaneState, StreamSource } from '../../api/streamTimeline'
import { StreamCombobox } from './StreamCombobox'
import type { ValueSuggest } from './streamSuggest'
import { rate, short } from './streamDraw'
import { dimensionLabel, type PreviewDimension } from './StreamLegend'
import { isLaneDrag, renderLanePreview, SPLIT_DND_TYPE } from './streamSplit'

export interface GutterLane {
  key: string
  label: string
  colour: string
  total: number
  spanMs: number
  pinned: boolean
  status: LaneState | null
  error: boolean
  isOther: boolean
  otherValues: number
}

export interface StreamLanesProps {
  lanes: GutterLane[]
  laneHeight: number
  scrollTop: number
  onScroll(top: number): void
  palette: string[]
  /** Absent: no colour button. */
  onColour?(lane: string, colour: string | null): void
  onPin(lane: string): void
  onHide(lane: string): void
  /** Absent: lanes can't be dragged or moved by keyboard. */
  onReorder?(lane: string, before: string | null): void
  onRetry(): void
  /** The current lanes dimension: the "Pin a lane" box suggests its values. */
  lanesBy: LaneDimension | PreviewDimension
  /** The panel's pinned lanes, rendered or not: the pin box never toggles one off. */
  pinned: string[]
  suggestValues?: ValueSuggest
  /** Set on /timeline: an Alt-drag (Option on macOS) carries the lane out into a new timeline. Unset: Alt-drag reorders. */
  split?: { panel: number; lanesBy: LaneDimension; source: StreamSource } | null
  /** A bitmap of the lane's strip for the Alt-drag preview; null when the lane is out of view. */
  snapshot?(lane: string): HTMLCanvasElement | null
}

const LANE_DND_TYPE = 'joxette:stream-lane'

/** A row's drag data: a split (`LaneDrag`) on an Alt-drag where the gutter can split, else a reorder. */
export function laneDragData(split: StreamLanesProps['split'], key: string, altKey: boolean): Record<string, unknown> {
  return split && altKey
    ? { type: SPLIT_DND_TYPE, panel: split.panel, lane: key, lanesBy: split.lanesBy, source: split.source }
    : { [LANE_DND_TYPE]: true, lane: key }
}

/**
 * Where `lane` lands when dropped on `target`'s `edge`: `top` goes before the target, `bottom`
 * before the lane after it (null: to the end). Null when the drop changes nothing.
 */
export function dropBefore(order: string[], lane: string, target: string, edge: Edge | null): { before: string | null } | null {
  if (lane === target || (edge !== 'top' && edge !== 'bottom')) return null
  const i = order.indexOf(target)
  if (i < 0) return null
  const before = edge === 'top' ? target : (order[i + 1] ?? null)
  if (before === lane) return null
  return { before }
}

export function StreamLanes(props: StreamLanesProps) {
  const scroller = useRef<HTMLDivElement>(null)
  const menuRef = useRef<HTMLDivElement>(null)
  const menuOpener = useRef<HTMLElement | null>(null)
  const [menu, setMenu] = useState<{ lane: string; left: number; top: number } | null>(null)
  const [pinText, setPinText] = useState('')
  const propsRef = useRef(props)
  propsRef.current = props
  const order = props.lanes.filter(l => !l.isOther).map(l => l.key)
  const orderRef = useRef(order)
  orderRef.current = order

  useEffect(() => {
    if (scroller.current && Math.abs(scroller.current.scrollTop - props.scrollTop) > 1) scroller.current.scrollTop = props.scrollTop
  }, [props.scrollTop])

  const closeMenu = (restoreFocus: boolean) => {
    setMenu(null)
    if (restoreFocus) menuOpener.current?.focus()
    menuOpener.current = null
  }
  const closeRef = useRef(closeMenu)
  closeRef.current = closeMenu

  // index.html 2311-2319: close the colour menu on an outside click or Esc. Focus moves into the
  // menu when it opens and back to its swatch button when it closes by Esc or a choice.
  useEffect(() => {
    if (!menu) return
    menuRef.current?.querySelector<HTMLButtonElement>('button')?.focus()
    const close = (e: Event) => {
      // By type, not instanceof: PointerEvent is missing in some environments (older jsdom, Safari < 13).
      if (e.type === 'keydown') {
        if ((e as KeyboardEvent).key !== 'Escape') return
        closeRef.current(true)
        return
      }
      if ((e.target as Element | null)?.closest?.('.sv-colour-menu, .sv-lane-colour')) return
      closeRef.current(false)
    }
    document.addEventListener('pointerdown', close)
    document.addEventListener('keydown', close, true)
    return () => {
      document.removeEventListener('pointerdown', close)
      document.removeEventListener('keydown', close, true)
    }
  }, [menu])

  /** Alt+↑ / Alt+↓ on a focused row: the keyboard path for reordering. */
  const moveByKey = (lane: string, dir: -1 | 1) => {
    const reorder = propsRef.current.onReorder
    if (!reorder) return
    const o = orderRef.current
    const i = o.indexOf(lane)
    if (i < 0) return
    if (dir < 0 && i > 0) reorder(lane, o[i - 1])
    if (dir > 0 && i < o.length - 1) reorder(lane, o[i + 2] ?? null)
  }

  return (
    <div className="sv-gutter">
      <div className="sv-axis-gap">
        <span>Lanes</span>
        <StreamCombobox label="Pin a lane" placeholder="Pin…" size={10} className="sv-pin-box" value={pinText} onChange={setPinText}
          onCommit={v => {
            if (!v) return
            // onPin toggles: a lane already pinned stays pinned.
            if (!props.pinned.includes(v)) props.onPin(v)
            setPinText('')
          }}
          suggest={(t, s) => (typeof props.lanesBy === 'string'
            ? props.suggestValues?.(props.lanesBy, t, s) ?? Promise.resolve([])
            : Promise.resolve([]))}
          suggestKey={['stream', 'pin', props.suggestValues?.scope ?? '', dimensionLabel(props.lanesBy)]} />
      </div>
      <div ref={scroller} className="sv-lanes-scroll" onScroll={e => props.onScroll(e.currentTarget.scrollTop)}>
        {props.lanes.map(lane => (
          <LaneRow key={lane.key} lane={lane} height={props.laneHeight} orderRef={orderRef} propsRef={propsRef}
            onMoveKey={moveByKey} reorderable={!!props.onReorder} colourable={!!props.onColour}
            onOpenColour={(opener, box) => {
              menuOpener.current = opener
              setMenu({ lane: lane.key, left: box.left, top: box.bottom + 6 })
            }} />
        ))}
      </div>
      {menu && (
        <div ref={menuRef} className="sv-colour-menu" role="dialog" aria-label="Lane colour" style={{ left: menu.left, top: menu.top }}>
          <div className="sv-colour-title">Colour for <b>{menu.lane}</b></div>
          <div className="sv-swatches">
            <button type="button" aria-label="Default" title="Default" className="sv-default"
              onClick={() => { props.onColour?.(menu.lane, null); closeMenu(true) }} />
            {props.palette.map((c, i) => (
              <button key={c + i} type="button" aria-label={`Colour ${i + 1}`} style={{ background: c }}
                onClick={() => { props.onColour?.(menu.lane, c); closeMenu(true) }} />
            ))}
          </div>
        </div>
      )}
    </div>
  )
}

interface LaneRowProps {
  lane: GutterLane
  height: number
  orderRef: React.RefObject<string[]>
  propsRef: React.RefObject<StreamLanesProps>
  onMoveKey(lane: string, dir: -1 | 1): void
  reorderable: boolean
  colourable: boolean
  onOpenColour(opener: HTMLElement, box: DOMRect): void
}

/** index.html 2383-2438 (row), 2459-2517 (drag reorder, here through pragmatic-drag-and-drop). */
function LaneRow({ lane, height, orderRef, propsRef, onMoveKey, onOpenColour, reorderable, colourable }: LaneRowProps) {
  const rowRef = useRef<HTMLDivElement>(null)
  const [edge, setEdge] = useState<Edge | null>(null)
  const [dragging, setDragging] = useState(false)
  const key = lane.key
  const isOther = lane.isOther

  useEffect(() => {
    const el = rowRef.current
    if (!el || isOther || !reorderable) return
    const cleanupDraggable = draggable({
      element: el,
      getInitialData: ({ input }) => laneDragData(propsRef.current?.split, key, input.altKey),
      onGenerateDragPreview: ({ nativeSetDragImage, source }) => {
        if (!isLaneDrag(source.data)) return   // a reorder keeps the browser's row preview
        const p = propsRef.current
        const l = p?.lanes.find(x => x.key === key)
        setCustomNativeDragPreview({
          nativeSetDragImage,
          getOffset: pointerOutsideOfPreview({ x: '16px', y: '8px' }),
          render: ({ container }) => renderLanePreview(container, { label: l?.label ?? key, colour: l?.colour ?? 'transparent' },
            p?.snapshot?.(key) ?? null),
        })
      },
      onDragStart: () => setDragging(true),
      onDrop: () => setDragging(false),
    })
    const cleanupDropTarget = dropTargetForElements({
      element: el,
      canDrop: ({ source }) => source.data[LANE_DND_TYPE] === true,
      getData: ({ input }) => attachClosestEdge({ [LANE_DND_TYPE]: true, lane: key } as Record<string, unknown>,
        { element: el, input, allowedEdges: ['top', 'bottom'] }),
      onDrag: ({ self, source }) => setEdge(source.data.lane === key ? null : extractClosestEdge(self.data)),
      onDragLeave: () => setEdge(null),
      onDrop: ({ self, source }) => {
        setEdge(null)
        const moved = source.data.lane
        if (typeof moved !== 'string') return
        const result = dropBefore(orderRef.current ?? [], moved, key, extractClosestEdge(self.data))
        if (result) propsRef.current?.onReorder?.(moved, result.before)
      },
    })
    return () => { cleanupDraggable(); cleanupDropTarget() }
  }, [key, isOther, reorderable, orderRef, propsRef])

  const p = propsRef.current!
  return (
    <div
      ref={rowRef}
      className={`sv-lane${dragging ? ' dragging' : ''}${edge === 'top' ? ' drop-before' : ''}${edge === 'bottom' ? ' drop-after' : ''}`}
      data-lane={isOther ? undefined : key}
      data-testid={`stream-lane-${key}`}
      style={{ height }}
      tabIndex={isOther ? undefined : 0}
      aria-label={isOther ? undefined : reorderable ? `${lane.label}. Alt+Up or Alt+Down moves the lane.` : lane.label}
      onKeyDown={e => {
        if (!reorderable || isOther || !e.altKey || e.target !== e.currentTarget) return
        if (e.key === 'ArrowUp' || e.key === 'ArrowDown') {
          e.preventDefault()
          onMoveKey(key, e.key === 'ArrowUp' ? -1 : 1)
        }
      }}
    >
      {!isOther && colourable && (
        <button type="button" className="sv-lane-colour" aria-label={`Choose a colour for ${lane.label}`}
          onClick={e => onOpenColour(e.currentTarget, e.currentTarget.getBoundingClientRect())}>
          <span className="sv-swatch" style={{ background: lane.colour }} />
        </button>
      )}
      {!isOther && reorderable && (
        <svg className="sv-grip" viewBox="0 0 8 14" fill="currentColor" aria-hidden="true">
          <circle cx="2" cy="2" r="1.1" /><circle cx="6" cy="2" r="1.1" /><circle cx="2" cy="7" r="1.1" />
          <circle cx="6" cy="7" r="1.1" /><circle cx="2" cy="12" r="1.1" /><circle cx="6" cy="12" r="1.1" />
        </svg>
      )}
      <div className="sv-lane-text" title={lane.label}>
        <span className="sv-name">{isOther ? `other (${lane.otherValues} values)` : lane.label}</span>
        <span className="sv-rate">
          {rate(lane.total, lane.spanMs)} · {short(lane.total)}
          {lane.status && lane.status !== 'recording' && (
            <span className="sv-badge warn">{lane.status === 'paused' ? 'not recording' : 'removed'}</span>
          )}
        </span>
      </div>
      {lane.error && (
        <button type="button" className="sv-lane-retry" onClick={() => p.onRetry()} title="Could not load; retry"
          aria-label={`Retry loading ${isOther ? `other (${lane.otherValues} values)` : lane.label}`}>Retry</button>
      )}
      {!isOther && (
        <span className="sv-lane-actions">
          <button type="button" className="sv-lane-pin" aria-pressed={lane.pinned}
            aria-label={`${lane.pinned ? 'Unpin' : 'Pin'} ${lane.label}`} title={lane.pinned ? 'Unpin' : 'Pin to the top'}
            onClick={() => p.onPin(key)}>
            <svg width="12" height="12" viewBox="0 0 16 16" fill={lane.pinned ? 'currentColor' : 'none'} stroke="currentColor"
              strokeWidth="1.4" strokeLinejoin="round" strokeLinecap="round" aria-hidden="true">
              <path d="M5.5 2h5l-.7 4.2 2.2 2.3v1H4v-1l2.2-2.3z" /><path d="M8 9.5V14" />
            </svg>
          </button>
          <button type="button" className="sv-lane-pin" aria-label={`Hide ${lane.label}`} title="Hide this lane"
            onClick={() => p.onHide(key)}>
            <svg width="12" height="12" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.4"
              strokeLinecap="round" aria-hidden="true"><path d="M2 8s2.2-4 6-4 6 4 6 4-2.2 4-6 4-6-4-6-4z" /><path d="M3 13L13 3" /></svg>
          </button>
        </span>
      )}
    </div>
  )
}
