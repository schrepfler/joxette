import { useEffect, useId, useMemo, useRef, useState } from 'react'
import type { SolModelRow } from '../../api/client'
import {
  formatSolDuration, freeParamName, isRefusal, timingEdit, type ElementRef, type SolEdit, type TimingRule, type TimingScope,
} from './solEdits'
import { btn, btnOff } from './buttonStyles'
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
  const hints = row && (row.medianOriginalMs !== null || row.p90OriginalMs !== null)
    ? [row.medianOriginalMs !== null ? `median ${formatSolDuration(row.medianOriginalMs)}` : null,
      row.p90OriginalMs !== null ? `p90 ${formatSolDuration(row.p90OriginalMs)}` : null].filter(Boolean).join(' · ')
    : null

  return (
    <div ref={rootRef} role="dialog" aria-label="Timing" className="sol-timing-panel"
      onKeyDown={(e) => { if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); onCancel() } }}
      style={{ background: 'var(--surface-paper)', border: '1px solid var(--rule)', padding: 12, display: 'grid', gap: 8, maxWidth: 360 }}>
      <div style={{ color: 'var(--ink-secondary)', fontSize: 12 }}>{scope === 'this' ? 'This element' : 'From here on'}</div>
      <div role="radiogroup" aria-label="Rule" style={{ display: 'grid', gap: 4 }}>
        {RULES.map((r) => (
          <label key={r.kind} style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
            <input type="radio" name={`${id}-rule`} checked={kind === r.kind} onChange={() => setKind(r.kind)} />
            {r.label}
          </label>
        ))}
      </div>
      {isWait && (
        <>
          <label style={{ display: 'grid', gap: 2 }}>
            <span>Duration</span>
            <input className="jx-input-box" value={duration} onChange={(e) => setDuration(e.target.value)} aria-invalid={problem !== null}
              style={{ fontFamily: 'var(--font-mono)' }} />
          </label>
          {longest > 0 && (
            <input type="range" aria-label="Duration, up to the recorded waits" min={0} max={SLIDER_STEPS} step={1}
              value={Math.min(SLIDER_STEPS, Math.round(Math.sqrt((typedMs ?? 0) / longest) * SLIDER_STEPS))}
              aria-valuetext={duration}
              // squared: the short waits, which most rules want, get most of the slider
              onChange={(e) => setDuration(formatSolDuration(roundMs((Number(e.target.value) / SLIDER_STEPS) ** 2 * longest)))} />
          )}
          <label style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
            <input type="checkbox" checked={useParam} onChange={(e) => setUseParam(e.target.checked)} />
            Use a parameter
          </label>
          {useParam && (
            <label style={{ display: 'grid', gap: 2 }}>
              <span>Parameter name</span>
              <input className="jx-input-box" value={paramName} onChange={(e) => setTypedName(e.target.value)} aria-invalid={nameRefused}
                autoComplete="off" spellCheck={false} style={{ fontFamily: 'var(--font-mono)' }} />
            </label>
          )}
        </>
      )}
      {kind === 'scale' && (
        <label style={{ display: 'grid', gap: 2 }}>
          <span>Factor</span>
          <input className="jx-input-box" value={factor} onChange={(e) => setFactor(e.target.value)} aria-invalid={problem !== null}
            style={{ fontFamily: 'var(--font-mono)' }} />
        </label>
      )}
      {hints && <div style={{ color: 'var(--ink-secondary)', fontSize: 12 }}>{hints}</div>}
      {preview.map((line, i) => <code key={i} style={{ fontFamily: 'var(--font-mono)', color: 'var(--ink-primary)' }}>{line}</code>)}
      {effect !== null && (
        <div role="status" data-testid="timing-effect" style={{ color: 'var(--ink-secondary)', fontSize: 12 }}>
          {effect === 'loading' ? 'Measuring the effect…' : effect === 'failed' ? "The effect couldn't be measured"
            : `First ${effect.scanned} entities replay in ${compactDuration(effect.after)} instead of ${compactDuration(effect.before)}`}
        </div>
      )}
      {error && <div role="alert" style={{ color: 'var(--signal-error-ink)', fontSize: 12 }}>{error}</div>}
      <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
        <button type="button" style={btn} onClick={onCancel}>Cancel</button>
        <button type="button" style={btnOff(error !== null || !edit || isRefusal(edit))}
          disabled={error !== null || !edit || isRefusal(edit)}
          onClick={() => { if (edit && !isRefusal(edit)) onApply(edit) }}>Apply</button>
      </div>
    </div>
  )
}
