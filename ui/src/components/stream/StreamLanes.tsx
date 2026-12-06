// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React lane gutter; hide button; recorder status and per-lane errors.
import { useEffect, useRef, useState } from 'react'
import type { LaneState } from '../../api/streamTimeline'
import { rate, short } from './streamDraw'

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

interface StreamLanesProps {
  lanes: GutterLane[]
  laneHeight: number
  scrollTop: number
  onScroll(top: number): void
  palette: string[]
  onColour(lane: string, colour: string | null): void
  onPin(lane: string): void
  onHide(lane: string): void
  onReorder(lane: string, before: string | null): void
  onRetry(): void
}

/** index.html 2459-2517: drag a lane by its label and drop it between two others. */
interface Drag { lane: string; startY: number; dy: number; active: boolean; before: string | null }

export function StreamLanes(props: StreamLanesProps) {
  const scroller = useRef<HTMLDivElement>(null)
  const [menu, setMenu] = useState<{ lane: string; left: number; top: number } | null>(null)
  const [drag, setDrag] = useState<Drag | null>(null)
  const dragRef = useRef<Drag | null>(null)
  dragRef.current = drag
  const propsRef = useRef(props)
  propsRef.current = props
  const dragging = drag !== null

  useEffect(() => {
    if (scroller.current && Math.abs(scroller.current.scrollTop - props.scrollTop) > 1) scroller.current.scrollTop = props.scrollTop
  }, [props.scrollTop])

  // index.html 2311-2319: close the colour menu on an outside click or Esc.
  useEffect(() => {
    if (!menu) return
    const close = (e: Event) => {
      // By type, not instanceof: PointerEvent is missing in some environments (older jsdom, Safari < 13).
      if (e.type === 'keydown' && (e as KeyboardEvent).key !== 'Escape') return
      if (e.type === 'pointerdown' && (e.target as Element | null)?.closest?.('.sv-colour-menu, .sv-lane-colour')) return
      setMenu(null)
    }
    document.addEventListener('pointerdown', close)
    document.addEventListener('keydown', close, true)
    return () => {
      document.removeEventListener('pointerdown', close)
      document.removeEventListener('keydown', close, true)
    }
  }, [menu])

  useEffect(() => {
    if (!dragging) return
    const move = (e: PointerEvent) => {
      const d = dragRef.current
      if (!d) return
      const dy = e.clientY - d.startY
      if (!d.active && Math.abs(dy) < 5) return
      const rows = [...(scroller.current?.querySelectorAll<HTMLElement>('.sv-lane[data-lane]') ?? [])]
        .filter(r => r.dataset.lane !== d.lane)
      const before = rows.find(r => {
        const box = r.getBoundingClientRect()
        return e.clientY < box.top + box.height / 2
      })?.dataset.lane ?? null
      const next = { ...d, dy, active: true, before }
      dragRef.current = next          // two moves can arrive before React re-renders
      setDrag(next)
    }
    const up = () => {
      const d = dragRef.current
      if (d?.active) propsRef.current.onReorder(d.lane, d.before)
      setDrag(null)
    }
    const cancel = () => setDrag(null)
    window.addEventListener('pointermove', move)
    window.addEventListener('pointerup', up)
    window.addEventListener('pointercancel', cancel)
    return () => {
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', up)
      window.removeEventListener('pointercancel', cancel)
    }
  }, [dragging])

  return (
    <div className={`sv-gutter${drag?.active ? ' reordering' : ''}`}>
      <div className="sv-axis-gap"><span>Lanes</span></div>
      <div ref={scroller} className="sv-lanes-scroll" onScroll={e => props.onScroll(e.currentTarget.scrollTop)}>
        {props.lanes.map(lane => {
          const dragging = drag?.active && drag.lane === lane.key
          const dropBefore = drag?.active && drag.before === lane.key
          return (
            <div
              key={lane.key}
              className={`sv-lane${dragging ? ' dragging' : ''}${dropBefore ? ' drop-before' : ''}`}
              data-lane={lane.isOther ? undefined : lane.key}
              data-testid={`stream-lane-${lane.key}`}
              style={{ height: props.laneHeight, transform: dragging ? `translateY(${drag!.dy}px)` : undefined }}
              onPointerDown={e => {
                if (lane.isOther || e.button !== 0 || (e.target as Element).closest('button')) return
                setDrag({ lane: lane.key, startY: e.clientY, dy: 0, active: false, before: null })
              }}
            >
              {!lane.isOther && (
                <button type="button" className="sv-lane-colour" aria-label={`Choose a colour for ${lane.label}`}
                  onClick={e => {
                    const box = e.currentTarget.getBoundingClientRect()
                    setMenu({ lane: lane.key, left: box.left, top: box.bottom + 6 })
                  }}>
                  <span className="sv-swatch" style={{ background: lane.colour }} />
                </button>
              )}
              {!lane.isOther && (
                <svg className="sv-grip" viewBox="0 0 8 14" fill="currentColor" aria-hidden="true">
                  <circle cx="2" cy="2" r="1.1" /><circle cx="6" cy="2" r="1.1" /><circle cx="2" cy="7" r="1.1" />
                  <circle cx="6" cy="7" r="1.1" /><circle cx="2" cy="12" r="1.1" /><circle cx="6" cy="12" r="1.1" />
                </svg>
              )}
              <div className="sv-lane-text" title={lane.label}>
                <span className="sv-name">{lane.isOther ? `other (${lane.otherValues} values)` : lane.label}</span>
                <span className="sv-rate">
                  {rate(lane.total, lane.spanMs)} · {short(lane.total)}
                  {lane.status && lane.status !== 'recording' && (
                    <span className="sv-badge warn">{lane.status === 'paused' ? 'not recording' : 'removed'}</span>
                  )}
                </span>
              </div>
              {lane.error && (
                <button type="button" className="sv-lane-retry" onClick={props.onRetry} title="Could not load; retry">Retry</button>
              )}
              {!lane.isOther && (
                <span className="sv-lane-actions">
                  <button type="button" className="sv-lane-pin" aria-pressed={lane.pinned}
                    aria-label={`${lane.pinned ? 'Unpin' : 'Pin'} ${lane.label}`} title={lane.pinned ? 'Unpin' : 'Pin to the top'}
                    onClick={() => props.onPin(lane.key)}>
                    <svg width="12" height="12" viewBox="0 0 16 16" fill={lane.pinned ? 'currentColor' : 'none'} stroke="currentColor"
                      strokeWidth="1.4" strokeLinejoin="round" strokeLinecap="round" aria-hidden="true">
                      <path d="M5.5 2h5l-.7 4.2 2.2 2.3v1H4v-1l2.2-2.3z" /><path d="M8 9.5V14" />
                    </svg>
                  </button>
                  <button type="button" className="sv-lane-pin" aria-label={`Hide ${lane.label}`} title="Hide this lane"
                    onClick={() => props.onHide(lane.key)}>
                    <svg width="12" height="12" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.4"
                      strokeLinecap="round" aria-hidden="true"><path d="M2 8s2.2-4 6-4 6 4 6 4-2.2 4-6 4-6-4-6-4z" /><path d="M3 13L13 3" /></svg>
                  </button>
                </span>
              )}
            </div>
          )
        })}
      </div>
      {menu && (
        <div className="sv-colour-menu" role="dialog" aria-label="Lane colour" style={{ left: menu.left, top: menu.top }}>
          <div className="sv-colour-title">Colour for <b>{menu.lane}</b></div>
          <div className="sv-swatches">
            <button type="button" aria-label="Default" title="Default" className="sv-default"
              onClick={() => { props.onColour(menu.lane, null); setMenu(null) }} />
            {props.palette.map((c, i) => (
              <button key={c + i} type="button" aria-label={`Colour ${i + 1}`} style={{ background: c }}
                onClick={() => { props.onColour(menu.lane, c); setMenu(null) }} />
            ))}
          </div>
        </div>
      )}
    </div>
  )
}
