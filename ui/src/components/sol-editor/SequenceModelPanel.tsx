import { useId } from 'react'
import type { SolModelRow } from '../../api/client'
import { SOL_NEUTRAL, type SolTagColor } from '../sol-colors'
import { compactDuration } from '../stream/streamDraw'
import '../stream/stream.css'
import { NO_POSITION_REASON, STALE_REASON, elementRefFor, isStale, type MenuContext } from './elementMenus'
import { isRefusal, timingEdit, type ElementRef, type SolEdit, type TimingRule, type TimingScope } from './solEdits'
import { btnCompact } from './buttonStyles'

export interface SequenceModelPanelProps {
  ctx: MenuContext
  tagColors: Record<string, SolTagColor>
  onEdit(edit: SolEdit): void
  onTiming(target: ElementRef | 'PREFIX' | 'SUFFIX', scope: TimingScope, rule?: TimingRule['kind']): void
}


function rowName(row: SolModelRow): string {
  if (row.kind === 'prefix') return 'Prefix'
  if (row.kind === 'suffix') return 'Suffix'
  return row.gap || row.kind === 'gap' ? '(gap)' : row.label ?? '(unnamed)'
}

export function SequenceModelPanel({ ctx, tagColors, onEdit, onTiming }: SequenceModelPanelProps) {
  const uid = useId()
  const { model, totalSequences } = ctx.result
  if (model.length === 0) {
    return <p style={{ color: 'var(--ink-secondary)', fontSize: 13 }}>No sequence matched — the model appears once one does</p>
  }
  const stale = isStale(ctx)
  return (
    <ul aria-label="Sequence model" style={{ listStyle: 'none', margin: 0, padding: 0, display: 'grid', gap: 4 }}>
      {model.map((row, i) => {
        const implicit = row.kind === 'prefix' || row.kind === 'suffix'
        const isGap = row.kind === 'gap'
        const ref = implicit || row.element === null ? null : elementRefFor(ctx, row.element)
        const target: ElementRef | 'PREFIX' | 'SUFFIX' | null =
          row.kind === 'prefix' ? 'PREFIX' : row.kind === 'suffix' ? 'SUFFIX' : ref
        const reason = implicit ? undefined : stale ? STALE_REASON : target === null ? NO_POSITION_REASON : undefined
        const what = implicit ? row.kind : isGap ? `gap ${row.element ?? i}` : rowName(row)
        const color = (row.label && tagColors[row.label]) || SOL_NEUTRAL
        const share = totalSequences > 0 ? Math.round((100 * row.count) / totalSequences) : 0
        const timing = row.medianOriginalMs !== null && row.p90OriginalMs !== null
          ? `median ${compactDuration(row.medianOriginalMs)} · p90 ${compactDuration(row.p90OriginalMs)}` : null
        const cut = target !== null && !reason ? timingEdit(ctx.query, target, 'this', { kind: 'cut' }) : null
        const cutReason = reason ?? (cut && isRefusal(cut) ? cut.refused : undefined)
        // Disabled buttons stay focusable (aria-disabled) and point at their reason, so keyboard and screen-reader users get it.
        const action = (label: string, text: string, why: string | undefined, onClick: () => void) => {
          const whyId = `${uid}-${i}-${label}`
          return <>
            <button type="button" style={{ ...btnCompact, opacity: why ? 0.55 : 1, cursor: why ? 'not-allowed' : 'pointer' }}
              aria-label={`${label} ${what}`} aria-disabled={why !== undefined ? true : undefined}
              aria-describedby={why !== undefined ? whyId : undefined} title={why}
              onClick={() => { if (why === undefined) onClick() }}>{text}</button>
            {why !== undefined && <span id={whyId} className="sv-visually-hidden">{why}</span>}
          </>
        }
        return (
          <li key={i} style={{ display: 'flex', alignItems: 'center', gap: 8, fontSize: 13 }}>
            <span aria-hidden style={{ width: 8, height: 8, background: color.strong, flex: 'none' }} />
            <span style={{ minWidth: 80, fontFamily: isGap || implicit ? undefined : 'var(--font-mono)' }}>{rowName(row)}</span>
            <span style={{ color: 'var(--ink-secondary)' }}>{`~${share}%`}</span>
            {timing && <span style={{ color: 'var(--ink-secondary)' }}>{timing}</span>}
            <span style={{ marginLeft: 'auto', display: 'flex', gap: 4 }}>
              {target !== null || reason ? <>
                {action('Cut', '✂', cutReason, () => { if (cut && !isRefusal(cut)) onEdit(cut) })}
                {action('Cap…', '⏱', reason, () => target && onTiming(target, 'this', 'cap'))}
                {action('Scale…', 'Scale…', reason, () => target && onTiming(target, 'this', 'scale'))}
                {row.kind === 'tag' && target !== null && typeof target !== 'string'
                  ? action('From here on…', 'From here on…', reason, () => onTiming(target, 'from-here'))
                  // keeps ✂ ⏱ Scale… in the same columns on every row
                  : <span aria-hidden style={{ ...btnCompact, visibility: 'hidden' }}>From here on…</span>}
              </> : null}
            </span>
          </li>
        )
      })}
    </ul>
  )
}
