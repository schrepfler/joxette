import { useEffect, useId, useMemo, useRef, useState } from 'react'
import type { SolModelRow } from '../../api/client'
import {
  formatSolDuration, freeParamName, isRefusal, timingEdit, type ElementRef, type SolEdit, type TimingRule, type TimingScope,
} from './solEdits'
import { Button } from '../../design/primitives'
import { compactDuration } from '../stream/streamDraw'
import { applyChanges } from './menuShared'
import type { RemainingScan } from './useRemaining'
import { useReplayTime } from './useReplayTime'
import { DURATION_HINT, solDurationMs } from './solParams'

type Kind = TimingRule['kind']
const RULES: { kind: Kind; label: string }[] = [
  { kind: 'cut', label: 'Cut' },
  { kind: 'cap', label: 'Cap at' },
  { kind: 'fixed', label: 'Fixed wait' },
  { kind: 'scale', label: 'Scale by' },
]

/** A SOL duration of 0 or more in milliseconds, or null. */
export function parseDuration(text: string): number | null {
  const ms = solDurationMs(text)
  // not `ms >= 0`: `-0.5ms` is cut to 0
  return ms !== null && !text.trim().startsWith('-') ? ms : null
}

const SLIDER_STEPS = 100
/** To two digits, whole milliseconds. */
const roundMs = (ms: number) => Math.round(Number(ms.toPrecision(2)))

export interface TimingPanelProps {
  target: ElementRef | 'PREFIX' | 'SUFFIX'
  scope: TimingScope
  query: string
  row: SolModelRow | null
  /** The rule selected when the panel opens (default: Cap at). */
  initialKind?: Kind
  /** What the preview scans, to say what the rule does to its replay time. */
  scan?: RemainingScan
  onApply(edit: SolEdit): void
  onCancel(): void
}

/** The form's accessible name. */
function titleOf(target: TimingPanelProps['target'], scope: TimingScope, row: SolModelRow | null): string {
  const name = target === 'PREFIX' ? 'the prefix' : target === 'SUFFIX' ? 'the suffix' : row?.label ?? (row?.kind === 'gap' ? 'an unnamed step' : null)
  if (scope === 'this') return `Timing for ${name ?? 'this step'}`
  return `Timing from ${name ?? 'here'} on`
}

export function TimingPanel({ target, scope, query, row, initialKind = 'cap', scan, onApply, onCancel }: TimingPanelProps) {
  const [kind, setKind] = useState<Kind>(initialKind)
  const [duration, setDuration] = useState('2s')
  const [factor, setFactor] = useState('2')
  const [useParam, setUseParam] = useState(false)
  /** Null until typed: the suggested name follows the rule. */
  const [typedName, setTypedName] = useState<string | null>(null)
  const paramName = typedName ?? freeParamName(query, kind === 'fixed' ? 'wait' : 'cap')
  const id = useId()

  const rootRef = useRef<HTMLDivElement>(null)
  // Take focus on mount (the selected rule), so the keyboard lands in the panel.
  useEffect(() => {
    rootRef.current?.querySelector<HTMLInputElement>('input[type="radio"]:checked')?.focus()
  }, [])

  const { rule, problem } = useMemo((): { rule: TimingRule | null; problem: string | null } => {
    if (kind === 'cut') return { rule: { kind: 'cut' }, problem: null }
    if (kind === 'scale') {
      const f = Number(factor)
      return Number.isFinite(f) && f > 0 && factor.trim() !== ''
        ? { rule: { kind: 'scale', factor: f }, problem: null }
        : { rule: null, problem: 'Use a number greater than 0' }
    }
    const ms = parseDuration(duration)
    if (ms === null) return { rule: null, problem: DURATION_HINT }
    // written as typed: from `ms`, 4.1min would be 245.999s
    const text = duration.replace(/\s/g, '')
    return { rule: { kind, ms, text, ...(useParam ? { param: paramName } : {}) }, problem: null }
  }, [kind, duration, factor, useParam, paramName])

  const edit = rule ? timingEdit(query, target, scope, rule) : null
  const refusal = edit && isRefusal(edit) ? edit.refused : null
  const error = problem ?? refusal
  const effect = useReplayTime(scan, query, edit && !isRefusal(edit) && problem === null ? applyChanges(query, edit.changes).text : null)
  /** The slider's end: past most of the recorded waits, and never short of what is typed. */
  const longest = Math.max(row?.p90OriginalMs ?? 0, (row?.medianOriginalMs ?? 0) * 2)
  const typedMs = parseDuration(duration)
  const isWait = kind === 'cap' || kind === 'fixed'
  // The lines the edit adds: with a parameter its declaration comes first.
  const preview = edit && !isRefusal(edit)
    ? (isWait && useParam ? [edit.changes[0], edit.changes.at(-1)!] : edit.changes.slice(-1)).map((c) => c.insert.trim())
    : []
  // Without a parameter the same edit works: the refusal is about its name.
  const nameRefused = refusal !== null && isWait && useParam && rule !== null
    && !isRefusal(timingEdit(query, target, scope, { ...rule, param: undefined } as TimingRule))
  const text = kind === 'scale' ? factor : duration
  const title = titleOf(target, scope, row)

  return (
    <div ref={rootRef} role="group" aria-label={title} className="sol-inline"
      onKeyDown={(e) => { if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); onCancel() } }}>
      {scope === 'from-here' && <div style={{ fontWeight: 600 }}>{title}</div>}
      <div className="sol-inline-line">
        {/* radios drawn as <Segmented>: the arrow keys move between the rules */}
        <div role="radiogroup" aria-label="Rule" className="jx-seg-frame">
          {RULES.map((r) => (
            <label key={r.kind} className="jx-seg-option">
              <input type="radio" className="sv-visually-hidden" name={`${id}-rule`} checked={kind === r.kind} onChange={() => setKind(r.kind)} />
              {r.label}
            </label>
          ))}
        </div>
        {kind !== 'cut' && (
          <input className="jx-input-box" aria-label={isWait ? 'Duration' : 'Factor'} value={text} aria-invalid={problem !== null}
            onChange={(e) => (isWait ? setDuration : setFactor)(e.target.value)} style={{ width: 76, fontFamily: 'var(--font-mono)' }} />
        )}
        {isWait && longest > 0 && (
          <input type="range" aria-label="Duration, up to the recorded waits" min={0} max={SLIDER_STEPS} step={1}
            value={Math.min(SLIDER_STEPS, Math.round(Math.sqrt((typedMs ?? 0) / longest) * SLIDER_STEPS))}
            aria-valuetext={duration} style={{ flex: '1 1 90px', minWidth: 0 }}
            // squared: the short waits, which most rules want, get most of the slider
            onChange={(e) => setDuration(formatSolDuration(roundMs((Number(e.target.value) / SLIDER_STEPS) ** 2 * longest)))} />
        )}
      </div>
      {isWait && (
        <div className="sol-inline-line">
          <label style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
            <input type="checkbox" checked={useParam} onChange={(e) => setUseParam(e.target.checked)} />
            Use a parameter
          </label>
          {useParam && (
            <input className="jx-input-box" aria-label="Parameter name" value={paramName} onChange={(e) => setTypedName(e.target.value)}
              aria-invalid={nameRefused} autoComplete="off" spellCheck={false} style={{ width: 120, fontFamily: 'var(--font-mono)' }} />
          )}
        </div>
      )}
      {preview.map((line, i) => <code key={i}>{line}</code>)}
      {error && <div role="alert" style={{ color: 'var(--signal-error-ink)', fontSize: 12 }}>{error}</div>}
      <div className="sol-inline-line">
        {effect !== null && (
          <span role="status" data-testid="timing-effect" className="sol-inline-note">
            {effect === 'loading' ? 'Measuring the effect…' : effect === 'failed' ? "The effect couldn't be measured"
              : `First ${effect.scanned} entities replay in ${compactDuration(effect.after)} instead of ${compactDuration(effect.before)}`}
          </span>
        )}
        <span className="sol-inline-actions">
          <Button type="button" size="sm" onClick={onCancel}>Cancel</Button>
          <Button type="button" size="sm" variant="primary"
            disabled={error !== null || !edit || isRefusal(edit)}
            onClick={() => { if (edit && !isRefusal(edit)) onApply(edit) }}>Apply</Button>
        </span>
      </div>
    </div>
  )
}
