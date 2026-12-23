// The session panel: how one example session (or all of them merged) replays. A recorded and a
// replayed track joined by warp bands, a playhead with playback, a dry-run log and a segment table.
import { useEffect, useMemo, useRef, useState } from 'react'
import type { SolSequenceExample } from '../../api/client'
import type { SolTagColor } from '../sol-colors'
import { compactDuration } from '../stream/streamDraw'
import '../stream/stream.css'
import { NOTHING_TO_PLAY, dryRunLog, mergedSchedule, recordedAt, sessionSchedule, warpBands, type WarpBand } from './scrubber'
import { Pause, Play } from 'lucide-react'
import { Button } from '../../design/primitives'
import type { MenuContext } from './menuShared'
import type { SolEdit } from './solEdits'
import { TimelineEdit } from './TimelineEdit'

const W = 1000
const REC_Y = 4
const REP_Y = 64
const TRACK_H = 24

const clock = (ms: number) => {
  const s = Math.floor(Math.max(ms, 0) / 1000)
  return `${String(Math.floor(s / 60)).padStart(2, '0')}:${String(s % 60).padStart(2, '0')}`
}

const hint = { fontSize: 12, color: 'var(--ink-secondary)' } as const
const cell = { padding: '2px 8px', textAlign: 'left' } as const

/** The replayed band at `t` and its replayed duration; a cut (zero-width) band is never under the pointer. */
function bandTitle(bands: WarpBand[], t: number): string {
  const wide = bands.filter((b) => b.rep1 > b.rep0)
  const b = wide.find((x) => t >= x.rep0 && t < x.rep1) ?? (wide.length > 0 && t >= wide[wide.length - 1].rep1 ? wide[wide.length - 1] : null)
  return b ? `${b.label} · replayed ${compactDuration(b.rep1 - b.rep0)}` : ''
}

export interface SessionPanelProps {
  examples: SolSequenceExample[]
  row: number | 'merged'
  onRow(r: number | 'merged'): void
  tagColors: Record<string, SolTagColor>
  speed: number
  dimmed: boolean
  /** Lets the steps be edited: the query and result the examples are of, and where the edits go. */
  edit?: { ctx: MenuContext; onEdit(edit: SolEdit): void; onUndo(): void }
}

export function SessionPanel({ examples, row, onRow, tagColors, speed, dimmed, edit }: SessionPanelProps) {
  const merged = row === 'merged'
  const ex = merged ? null : examples[row] ?? examples[0] ?? null

  const schedule = useMemo(
    () => merged ? mergedSchedule(examples, speed) : ex ? sessionSchedule(ex) : [],
    [merged, examples, speed, ex])
  const bands = useMemo(() => ex ? warpBands(ex, tagColors) : [], [ex, tagColors])
  const total = merged ? schedule.reduce((m, e) => Math.max(m, e.atMs), 0) : ex?.replayedTotalMs ?? 0

  const [playhead, setPlayhead] = useState(0)
  const [playing, setPlaying] = useState(false)
  /** The replayed band under the pointer, named on the range input (it lies over the bands' own tooltips). */
  const [hoverBand, setHoverBand] = useState('')
  /** The playhead for the animation frames; written only by effects and event handlers, never during render. */
  const head = useRef(0)
  const at = Math.min(playhead, total)
  /** Selected bands, by index, and the drag that selects more: its start, in recorded time. */
  const [chosen, setChosen] = useState<ReadonlySet<number>>(() => new Set())
  const brush = useRef<{ from: number; add: ReadonlySet<number> } | null>(null)

  // A different session (or a new result) starts again from 0.
  useEffect(() => { setPlaying(false); head.current = 0; setPlayhead(0) }, [row, examples])
  // an appended page leaves the session as it is
  useEffect(() => { setChosen(new Set()); brush.current = null }, [ex])

  useEffect(() => {
    if (!playing) return
    let raf = 0
    let last = performance.now()
    const tick = () => {
      const t = performance.now()
      const next = Math.min(head.current + (t - last), total)
      last = t
      head.current = next
      setPlayhead(next)
      if (next >= total) setPlaying(false)
      else raf = requestAnimationFrame(tick)
    }
    raf = requestAnimationFrame(tick)
    return () => cancelAnimationFrame(raf)
  }, [playing, total])

  const seek = (ms: number) => { setPlaying(false); head.current = ms; setPlayhead(ms) }

  if (examples.length === 0) return null

  const log = dryRunLog(schedule, at)
  const recTotal = ex?.originalTotalMs ?? 0
  const recX = (ms: number) => (recTotal > 0 ? (ms / recTotal) * W : 0)
  const repX = (ms: number) => (total > 0 ? (ms / total) * W : 0)
  const title = merged ? `All ${examples.length}, merged` : `${ex!.entityId} · how it replays`
  const nothing = total <= 0
  const canEdit = edit !== undefined && ex !== null && ex.segments.length > 0
  const picked = canEdit ? [...chosen].filter((i) => i < bands.length).sort((a, b) => a - b) : []
  const brushTo = (e: React.PointerEvent<SVGRectElement>) => {
    const b = brush.current
    const box = e.currentTarget.getBoundingClientRect()
    if (!b || box.width <= 0) return
    const to = Math.min(Math.max((e.clientX - box.left) / box.width, 0), 1) * recTotal
    const [lo, hi] = [Math.min(b.from, to), Math.max(b.from, to)]
    setChosen(new Set([...b.add, ...bands.flatMap((x, i) => (x.rec0 < Math.max(hi, lo + 1e-6) && x.rec1 > lo ? [i] : []))]))
  }
  // Recorded time no band covers (removed records, a dropped prefix): the rows then sum to the Total.
  const uncovered = Math.max(0, recTotal - bands.reduce((n, b) => n + b.rec1 - b.rec0, 0))

  return (
    <section data-testid="session-panel" data-stale={dimmed ? 'true' : undefined} aria-label="Session replay"
      style={{ display: 'grid', gap: 8, padding: 8, borderTop: '1px solid var(--rule)', opacity: dimmed ? 0.65 : 1 }}>
      <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' }}>
        <strong style={{ fontSize: 13 }}>{title}</strong>
        <select className="jx-input-box" aria-label="Session" value={merged ? 'merged' : String(row)}
          onChange={(e) => onRow(e.target.value === 'merged' ? 'merged' : Number(e.target.value))}>
          {examples.map((x, i) => <option key={i} value={String(i)}>{x.entityId}</option>)}
          <option value="merged">{`All ${examples.length}, merged`}</option>
        </select>
        <Button type="button" style={{ minWidth: 80 }} size="sm" leading={playing ? <Pause size={14} aria-hidden /> : <Play size={14} aria-hidden />} aria-label={playing ? 'Pause preview' : 'Play preview'}
          disabled={nothing} title={nothing ? NOTHING_TO_PLAY : undefined}
          onClick={() => {
            if (playing) { setPlaying(false); return }
            head.current = at >= total ? 0 : at
            setPlayhead(head.current)
            setPlaying(true)
          }}>{playing ? 'Pause' : 'Play'}</Button>
        <span style={{ ...hint, fontFamily: 'var(--font-mono)', fontVariantNumeric: 'tabular-nums' }}>
          {`${clock(at)} / ${clock(total)}`}
        </span>
      </div>

      {!merged && <div style={hint}>{`Recorded · ${compactDuration(recTotal)}`}</div>}
      <div style={{ position: 'relative' }}>
        <svg viewBox={`0 0 ${W} 92`} preserveAspectRatio="none" width="100%" height={92} role="img"
          aria-label={merged ? 'Replayed track of every session' : 'Recorded and replayed tracks'}>
          {!merged && bands.map((b, i) => (
            <g key={i}>
              <polygon fill={b.colour.strong} fillOpacity={0.18}
                points={`${recX(b.rec0)},${REC_Y + TRACK_H} ${recX(b.rec1)},${REC_Y + TRACK_H} ${repX(b.rep1)},${REP_Y} ${repX(b.rep0)},${REP_Y}`} />
              <rect x={recX(b.rec0)} y={REC_Y} width={Math.max(recX(b.rec1) - recX(b.rec0), 0)} height={TRACK_H} fill={b.colour.strong}>
                <title>{b.label}</title>
              </rect>
              {chosen.has(i) && canEdit && (
                <rect data-testid="chosen-band" x={recX(b.rec0)} y={REC_Y} width={Math.max(recX(b.rec1) - recX(b.rec0), 2)} height={TRACK_H}
                  fill="none" strokeWidth={3} vectorEffect="non-scaling-stroke" style={{ stroke: 'var(--ink-primary)' }} />
              )}
              <rect x={repX(b.rep0)} y={REP_Y} width={Math.max(repX(b.rep1) - repX(b.rep0), 0)} height={TRACK_H} fill={b.colour.strong}>
                <title>{b.label}</title>
              </rect>
            </g>
          ))}
          {merged && <rect x={0} y={REP_Y} width={W} height={TRACK_H} style={{ fill: 'var(--surface-sunken, var(--rule))' }} />}
          {merged && schedule.map((e, i) => (
            <line key={i} x1={repX(e.atMs)} x2={repX(e.atMs)} y1={REP_Y} y2={REP_Y + TRACK_H}
              style={{ stroke: 'var(--ink-secondary)' }} strokeWidth={1} vectorEffect="non-scaling-stroke" />
          ))}
          {!merged && (
            <line data-testid="recorded-line" x1={recX(recordedAt(bands, at))} x2={recX(recordedAt(bands, at))}
              y1={REC_Y} y2={REC_Y + TRACK_H} strokeDasharray="4 3" strokeWidth={2} vectorEffect="non-scaling-stroke"
              style={{ stroke: 'var(--ink-primary)' }} />
          )}
          {canEdit && (
            // the whole track takes the drag; the steps are also ticked in the table, which the keyboard reaches
            <rect data-testid="recorded-brush" x={0} y={REC_Y} width={W} height={TRACK_H} fill="transparent"
              style={{ cursor: 'crosshair', touchAction: 'none' }}
              onPointerDown={(e) => {
                const box = e.currentTarget.getBoundingClientRect()
                if (e.button !== 0 || box.width <= 0) return
                e.currentTarget.setPointerCapture?.(e.pointerId)
                brush.current = { from: ((e.clientX - box.left) / box.width) * recTotal, add: e.shiftKey ? chosen : new Set() }
                brushTo(e)
              }}
              onPointerMove={brushTo} onPointerUp={() => { brush.current = null }} onPointerCancel={() => { brush.current = null }}>
              <title>Drag to select steps</title>
            </rect>
          )}
          <line x1={repX(at)} x2={repX(at)} y1={REP_Y - 4} y2={REP_Y + TRACK_H + 4} strokeWidth={2}
            vectorEffect="non-scaling-stroke" style={{ stroke: 'var(--ink-primary)' }} />
        </svg>
        <input type="range" aria-label="Playhead" min={0} max={total} step={1} value={at}
          title={hoverBand}
          onChange={(e) => seek(Number(e.target.value))}
          onPointerMove={(e) => {
            const box = e.currentTarget.getBoundingClientRect()
            const t = box.width > 0 ? ((e.clientX - box.left) / box.width) * total : 0
            setHoverBand(merged ? '' : bandTitle(bands, t))
          }}
          onPointerLeave={() => setHoverBand('')}
          onKeyDown={(e) => {
            // step=1 reaches the exact end; the arrow keys still move in useful strides.
            const stride = e.key === 'ArrowRight' || e.key === 'ArrowUp' ? 100 : e.key === 'ArrowLeft' || e.key === 'ArrowDown' ? -100
              : e.key === 'PageUp' ? 1000 : e.key === 'PageDown' ? -1000 : 0
            if (stride === 0) return
            e.preventDefault()
            seek(Math.min(Math.max(at + stride, 0), total))
          }}
          className="sv-playhead" style={{ position: 'absolute', left: 0, top: REP_Y, width: '100%', height: TRACK_H, margin: 0, cursor: 'ew-resize' }} />
      </div>
      <div style={hint}>{`Replayed · ${compactDuration(total)}`}</div>
      {canEdit && (
        <TimelineEdit ctx={edit.ctx} example={ex} selected={picked} labels={picked.map((i) => bands[i].label)}
          onEdit={edit.onEdit} onUndo={edit.onUndo} onClear={() => setChosen(new Set())} />
      )}

      <div role="log" aria-live="off" aria-label="At the playhead (dry run, nothing reaches Kafka)"
        title="At the playhead (dry run, nothing reaches Kafka)"
        style={{ display: 'grid', gap: 2, fontFamily: 'var(--font-mono)', fontSize: 12 }}>
        {log.length === 0 && <span style={hint}>Nothing at the playhead</span>}
        {log.map((r, i) => (
          <div key={i} data-status={r.status} data-event={r.event} data-entity={r.entityId}
            style={{ display: 'flex', gap: 8, color: r.status === 'sent' ? 'var(--ink-primary)' : 'var(--ink-secondary)' }}>
            <span style={{ fontVariantNumeric: 'tabular-nums' }}>{compactDuration(r.atMs)}</span>
            <span>{r.event}</span>
            {merged && <span>{r.entityId}</span>}
            <span>{r.where}</span>
            <span>{r.status === 'next' ? `next ${r.note}` : r.status === 'not-sent' ? 'not sent' : 'sent'}{r.status !== 'next' && r.note ? ` · ${r.note}` : ''}</span>
          </div>
        ))}
      </div>

      {ex && (
        <table style={{ borderCollapse: 'collapse', fontSize: 12 }}>
          <thead>
            <tr style={{ color: 'var(--ink-secondary)' }}>
              <th style={cell}>Segment</th><th style={cell}>Events</th><th style={cell}>Recorded</th><th style={cell}>Replayed</th>
            </tr>
          </thead>
          <tbody>
            {/* `count` is the whole segment, past the 80-event cap too; an unmatched example has only its shown events. */}
            {bands.map((b, i) => {
              const seg = b.segment === null ? null : ex.segments[b.segment]
              return (
                <tr key={i} style={{ borderTop: '1px solid var(--rule)' }}>
                  <td style={cell}>
                    {canEdit ? (
                      <label style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
                        <input type="checkbox" checked={chosen.has(i)} aria-label={`Select ${b.label}`} onChange={(e) => {
                          const next = new Set(chosen)
                          if (e.target.checked) next.add(i)
                          else next.delete(i)
                          setChosen(next)
                        }} />
                        {b.label}
                      </label>
                    ) : b.label}
                  </td>
                  <td style={cell}>{seg ? seg.count : ex.events.length}</td>
                  <td style={cell}>{compactDuration(b.rec1 - b.rec0)}</td>
                  <td style={cell}>{compactDuration(b.rep1 - b.rep0)}</td>
                </tr>
              )
            })}
            {uncovered > 0 && (
              <tr style={{ borderTop: '1px solid var(--rule)', color: 'var(--ink-secondary)' }}>
                <td style={cell}>Uncovered</td>
                <td style={cell} />
                <td style={cell}>{compactDuration(uncovered)}</td>
                <td style={cell} />
              </tr>
            )}
            <tr style={{ borderTop: '1px solid var(--rule)', fontWeight: 600 }}>
              <td style={cell}>Total</td>
              <td style={cell}>{bands.reduce((n, b) => n + (b.segment === null ? ex.events.length : ex.segments[b.segment].count), 0)}</td>
              <td style={cell}>{compactDuration(ex.originalTotalMs)}</td>
              <td style={cell}>{compactDuration(ex.replayedTotalMs)}</td>
            </tr>
          </tbody>
        </table>
      )}
    </section>
  )
}
