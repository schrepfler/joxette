import { useId, type CSSProperties } from 'react'
import type { SolModelRow } from '../../api/client'
import { SOL_NEUTRAL, washCss, type SolTagColor } from '../sol-colors'
import type { StepHighlight } from '../stream/sequenceLayout'
import { compactDuration } from '../stream/streamDraw'
import '../stream/stream.css'
import { NO_POSITION_REASON, STALE_REASON, elementRefFor, isStale, type MenuContext } from './elementMenus'
import { isRefusal, timingEdit, type ElementRef, type SolEdit, type TimingRule, type TimingScope } from './solEdits'
import type { ReactNode } from 'react'
import { Scissors, Timer } from 'lucide-react'
import { Button } from '../../design/primitives'
import { modelChain } from './modelChain'

type ModelAction = 'Cut' | 'Cap…' | 'Scale…' | 'From here on…'

export interface SequenceModelPanelProps {
  ctx: MenuContext
  tagColors: Record<string, SolTagColor>
  onEdit(edit: SolEdit): void
  onTiming(target: ElementRef | 'PREFIX' | 'SUFFIX', scope: TimingScope, rule?: TimingRule['kind']): void
  /** The step drawn highlighted in the result tabs; its name button is pressed. */
  highlight: StepHighlight | null
  onHighlight(h: StepHighlight | null): void
  /** A form for one step, shown under its row; above the steps when it is for none of them. `by`: the action it was opened with. */
  form?: { target: ElementRef | 'PREFIX' | 'SUFFIX' | null; by?: ModelAction; node: ReactNode } | null
  /** Shows a heading that says what the numbers cover, where the tab beside the model covers something else. */
  extentNote?: string
  /** Why the steps can't be highlighted: their name buttons are disabled with this reason. */
  highlightOff?: string
}

const NOT_MATCHED_WHY = "These sequences had every step but don't count as matched: the if condition, the end of the pattern, an empty match or another operation ruled them out"
// Fixed columns, so every bar starts at the same x. A step's first line never wraps: the widest one (100%, a
// 5-digit count and a loss in points) fits the panel's 320px minimum, scrollbar included.
const SWATCH = 8
const GAP = 6
const NAME_WIDTH = 88
const PERCENT_WIDTH = 34
const BAR_WIDTH = 48
const COUNT_WIDTH = 38
const secondary = { color: 'var(--ink-secondary)' }
const nowrap: CSSProperties = { flex: 'none', whiteSpace: 'nowrap' }

export function SequenceModelPanel({ ctx, tagColors, onEdit, onTiming, highlight, onHighlight, form, extentNote, highlightOff }: SequenceModelPanelProps) {
  const uid = useId()
  const { model, totalSequences } = ctx.result
  if (model.length === 0) {
    return (
      <>
        {form?.node}
        <p style={{ ...secondary, fontSize: 13 }}>
          {totalSequences === 0 ? 'No sequences in this window' : 'Add a match to the query to see its steps'}
        </p>
      </>
    )
  }
  const stale = isStale(ctx)
  const steps = modelChain(model, totalSequences, ctx.result.matchedSequences)

  const holdsForm = (row: SolModelRow | null): boolean => {
    const target = form?.target
    if (!row || !target) return false
    return typeof target === 'string' ? row.kind === target.toLowerCase()
      : row.sourceStart === target.sourceStart && row.sourceEnd === target.sourceEnd
  }
  const formAt = form ? steps.findIndex((s) => holdsForm(s.row)) : -1
  // an item of its own with a fixed key: what was typed stays when a new preview moves the step
  const formItem = form && <li key="form" style={{ listStyle: 'none' }}>{form.node}</li>

  const actions = (row: SolModelRow, i: number, name: string) => {
    const implicit = row.kind === 'prefix' || row.kind === 'suffix'
    const ref = implicit || row.element === null ? null : elementRefFor(ctx, row.element)
    const target: ElementRef | 'PREFIX' | 'SUFFIX' | null =
      row.kind === 'prefix' ? 'PREFIX' : row.kind === 'suffix' ? 'SUFFIX' : ref
    const reason = implicit ? undefined : stale ? STALE_REASON : target === null ? NO_POSITION_REASON : undefined
    if (target === null && !reason) return null
    const what = implicit ? row.kind : row.kind === 'gap' ? `gap ${row.element ?? i}` : name
    const cut = target !== null && !reason ? timingEdit(ctx.query, target, 'this', { kind: 'cut' }) : null
    const cutReason = reason ?? (cut && isRefusal(cut) ? cut.refused : undefined)
    // Disabled buttons stay focusable (aria-disabled) and point at their reason, so keyboard and screen-reader users get it.
    const action = (label: ModelAction, text: ReactNode, why: string | undefined, onClick: () => void) => {
      const whyId = `${uid}-${i}-${label}`
      return <>
        <Button type="button" style={{ padding: '4px 7px' }} size="sm"
          aria-label={`${label} ${what}`} aria-disabled={why !== undefined ? true : undefined}
          aria-describedby={why !== undefined ? whyId : undefined} title={why}
          aria-expanded={label === 'Cut' ? undefined : form?.by === label && holdsForm(row)}
          onClick={() => { if (why === undefined) onClick() }}>{text}</Button>
        {why !== undefined && <span id={whyId} className="sv-visually-hidden">{why}</span>}
      </>
    }
    return (
      <span style={{ display: 'flex', flexWrap: 'wrap', gap: 4, minWidth: 0 }}>
        {action('Cut', <Scissors size={14} aria-hidden />, cutReason, () => { if (cut && !isRefusal(cut)) onEdit(cut) })}
        {action('Cap…', <Timer size={14} aria-hidden />, reason, () => target && onTiming(target, 'this', 'cap'))}
        {action('Scale…', 'Scale…', reason, () => target && onTiming(target, 'this', 'scale'))}
        {row.kind === 'tag' && target !== null && typeof target !== 'string'
          && action('From here on…', 'From here on…', reason, () => onTiming(target, 'from-here'))}
      </span>
    )
  }

  const list = (
    <ul aria-label="Sequence model" style={{ listStyle: 'none', margin: 0, padding: 0, display: 'grid', gap: 2 }}
      onKeyDown={(e) => { if (e.key === 'Escape' && highlight !== null && !highlightOff) onHighlight(null) }}>
      {/* one array, above the steps included: the form moves between places without being made anew */}
      {[formAt < 0 && formItem, ...steps.flatMap((step, i) => {
        const { row, reach } = step
        const color = (row?.label && tagColors[row.label]) || SOL_NEUTRAL
        const target: StepHighlight | null = row === null ? null
          : row.kind === 'prefix' || row.kind === 'suffix' ? row.kind : row.element
        const pressed = target !== null && target === highlight
        const nameStyle: CSSProperties = {
          width: NAME_WIDTH, flex: 'none', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap',
          fontFamily: step.kind === 'tag' ? 'var(--font-mono)' : undefined,
        }
        const timing = row && row.medianOriginalMs !== null && row.p90OriginalMs !== null
          ? `median ${compactDuration(row.medianOriginalMs)} · p90 ${compactDuration(row.p90OriginalMs)}` : null
        // the last step before Matched that shows a reach (All always does)
        const why = step.kind === 'matched' && reach !== null
          && reach.count < steps.slice(0, i).flatMap((s) => s.reach ?? []).at(-1)!.count
          ? NOT_MATCHED_WHY : undefined
        const buttons = row && actions(row, i - 1, step.name)
        const item = (
          <li key={i} title={why} aria-describedby={why ? `${uid}-why` : undefined} style={{ fontSize: 13 }}>
            {i > 0 && <div aria-hidden style={{ ...secondary, lineHeight: 1, marginBottom: 2 }}>↓</div>}
            <div data-line="1" style={{ display: 'flex', flexWrap: 'nowrap', alignItems: 'center', columnGap: GAP }}>
              <span aria-hidden style={{ width: SWATCH, height: SWATCH, background: row ? color.strong : undefined, flex: 'none' }} />
              {target === null
                ? <span title={row ? step.name : undefined} style={nameStyle}>{step.name}</span>
                : <button type="button" className="sm-step" title={highlightOff ? `${step.name}\n${highlightOff}` : step.name}
                    aria-pressed={pressed} aria-disabled={highlightOff ? true : undefined} aria-describedby={highlightOff ? `${uid}-off` : undefined}
                    style={highlightOff ? { ...nameStyle, cursor: 'not-allowed' } : nameStyle}
                    onClick={() => { if (!highlightOff) onHighlight(pressed ? null : target) }}>{step.name}</button>}
              {reach && <>
                <span style={{ ...nowrap, width: PERCENT_WIDTH, textAlign: 'right' }}>{`${reach.percent}%`}</span>
                <span className="sv-visually-hidden"> of scanned sequences, </span>
                <span aria-hidden style={{ width: BAR_WIDTH, height: 8, flex: 'none', background: washCss(SOL_NEUTRAL) }}>
                  <span style={{ display: 'block', width: `${reach.percent}%`, height: '100%', background: color.strong }} />
                </span>
                <span style={{ ...secondary, ...nowrap, width: COUNT_WIDTH }}>{reach.count}</span>
              </>}
              {step.drop !== null && <span style={nowrap}>{`(\u2212${step.drop} pts)`}</span>}
              {step.inMatches !== null && <span style={{ ...secondary, ...nowrap }}>{`in ${step.inMatches}% of matches`}</span>}
            </div>
            {(timing || buttons) && (
              <div data-line="2" style={{ display: 'flex', flexWrap: 'nowrap', alignItems: 'center', columnGap: GAP, paddingLeft: SWATCH + GAP, marginTop: 2 }}>
                {timing && <span style={{ ...secondary, ...nowrap }}>{timing}</span>}
                {buttons}
              </div>
            )}
            {why && <span id={`${uid}-why`} className="sv-visually-hidden">{why}</span>}
          </li>
        )
        return i === formAt ? [item, formItem] : [item]
      })]}
    </ul>
  )
  return (
    <>
      {extentNote && (
        <div data-testid="model-extent" style={{ ...secondary, fontSize: 12, marginBottom: 4 }}>{`Sequence model · ${extentNote}`}</div>
      )}
      {highlightOff && <span id={`${uid}-off`} className="sv-visually-hidden">{highlightOff}</span>}
      {list}
    </>
  )
}
