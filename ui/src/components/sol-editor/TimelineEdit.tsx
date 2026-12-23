// The timeline's edits: what can be done with the steps selected on the recorded track, and the lines that did it.
// Everything is written into the query; undo is the text's.
import { useState } from 'react'
import type { SolModelRow, SolSequenceExample } from '../../api/client'
import { ModalDialog } from '../ModalDialog'
import { Button } from '../../design/primitives'
import { elementRefFor } from './elementMenus'
import { findStep, stepKey } from './followStep'
import { isStale, NO_POSITION_REASON, previewOf, STALE_REASON, type MenuContext } from './menuShared'
import { isRefusal, type Refusal, type SolEdit } from './solEdits'
import { DURATION_HINT } from './solParams'
import { editLines, NO_PLACE_REASON, pasteSteps, removeLine, removeSteps, repeatSteps, timeSteps, type StepTarget } from './stepEdits'
import { parseDuration } from './TimingPanel'

/** Copied steps, found again in a later text by what they are. */
export interface Clipboard { label: string; steps: (string | { key: string })[]; count: number }

export interface TimelineEditProps {
  ctx: MenuContext
  example: SolSequenceExample
  /** Indices into the example's segments, in order. */
  selected: number[]
  labels: string[]
  onEdit(edit: SolEdit): void
  onUndo(): void
  onClear(): void
}

const quiet = { fontSize: 12, color: 'var(--ink-secondary)' } as const

const targetOf = (ctx: MenuContext, example: SolSequenceExample, segment: number): StepTarget | null => {
  const seg = example.segments[segment]
  return seg.kind === 'prefix' ? 'PREFIX' : seg.kind === 'suffix' ? 'SUFFIX' : seg.element === null ? null : elementRefFor(ctx, seg.element)
}

/** A step of the pattern that takes at least one event in every match. */
const alwaysThere = (model: SolModelRow[], element: number | null) =>
  element !== null && model.find((r) => r.element === element)?.optional === false

export function TimelineEdit({ ctx, example, selected, labels, onEdit, onUndo, onClear }: TimelineEditProps) {
  const [limit, setLimit] = useState('2s')
  const [clip, setClip] = useState<Clipboard | null>(null)
  /** An edit that sends messages again, until it is confirmed. */
  const [asking, setAsking] = useState<{ edit: SolEdit; count: number } | null>(null)

  const stale = isStale(ctx)
  const targets = selected.map((i) => targetOf(ctx, example, i))
  const steps = targets.filter((t): t is StepTarget => t !== null)
  const blocked = stale ? STALE_REASON : steps.length < targets.length ? NO_POSITION_REASON : null
  const lines = editLines(ctx.query)
  const last = selected.at(-1)
  const lastThere = last !== undefined && alwaysThere(ctx.result.model, example.segments[last].element)
  const count = selected.reduce((n, i) => n + example.segments[i].count, 0)
  const ms = parseDuration(limit)

  const pasted = clip?.steps.map((s): StepTarget | null => {
    if (typeof s === 'string') return s as StepTarget
    const at = findStep(ctx.query, s.key)
    return at && { kind: 'tag', label: null, ...at }
  })
  const paste = (side: 'before' | 'after', move: boolean): SolEdit | Refusal => {
    if (!pasted || pasted.some((s) => s === null)) return { refused: 'The copied steps are no longer in the query' }
    if (selected.length !== 1) return { refused: 'Select one step to paste next to' }
    return lastThere ? pasteSteps(ctx.query, pasted as StepTarget[], steps[0], side, move) : { refused: NO_PLACE_REASON }
  }

  const button = (label: string, make: () => SolEdit | Refusal, again?: number) => {
    const edit = blocked !== null ? { refused: blocked } : make()
    const why = isRefusal(edit) ? edit.refused : undefined
    return (
      <Button key={label} type="button" size="sm" aria-disabled={why !== undefined ? true : undefined}
        title={why ?? previewOf(ctx.query, edit as SolEdit)}
        onClick={() => {
          if (isRefusal(edit)) return
          if (again !== undefined) setAsking({ edit, count: again })
          else onEdit(edit)
        }}>{label}</Button>
    )
  }

  return (
    <div style={{ display: 'grid', gap: 6 }}>
      {selected.length === 0
        ? <p style={{ ...quiet, margin: 0 }}>Drag over the recorded track, or tick steps below, to edit them</p>
        : (
          <div role="toolbar" aria-label="Edit the selected steps" style={{ display: 'flex', flexWrap: 'wrap', gap: 4, alignItems: 'center' }}>
            <span style={{ ...quiet, marginRight: 4 }}>{`${labels.join(', ')} · ${count} ${count === 1 ? 'event' : 'events'} here`}</span>
            {button('Cut the time', () => timeSteps(ctx.query, steps, { kind: 'cut' }))}
            {button('Trim gaps to', () => ms === null ? { refused: DURATION_HINT }
              : timeSteps(ctx.query, steps, { kind: 'cap', ms, text: limit.replace(/\s/g, '') }))}
            <input className="jx-input-box" aria-label="Longest gap" value={limit} aria-invalid={ms === null} style={{ width: 64, fontFamily: 'var(--font-mono)' }}
              onChange={(e) => setLimit(e.target.value)} />
            {button('Remove events', () => removeSteps(ctx.query, steps))}
            {button('Repeat…', () => repeatSteps(ctx.query, steps, lastThere), count)}
            <Button type="button" size="sm" disabled={blocked !== null} title={blocked ?? undefined}
              onClick={() => setClip({
                label: labels.join(', '), count,
                steps: steps.map((s) => (typeof s === 'string' ? s : { key: stepKey(ctx.query, s)! })),
              })}>Copy</Button>
            <Button type="button" size="sm" variant="ghost" onClick={onClear}>Clear selection</Button>
          </div>
        )}
      {clip && (
        <div role="toolbar" aria-label="Paste the copied steps" style={{ display: 'flex', flexWrap: 'wrap', gap: 4, alignItems: 'center' }}>
          <span style={{ ...quiet, marginRight: 4 }}>{`Copied ${clip.label}`}</span>
          {button('Paste before…', () => paste('before', false), clip.count)}
          {button('Paste after…', () => paste('after', false), clip.count)}
          {button('Move before', () => paste('before', true))}
          {button('Move after', () => paste('after', true))}
          <Button type="button" size="sm" variant="ghost" onClick={() => setClip(null)}>Forget</Button>
        </div>
      )}
      {lines.length > 0 && (
        <details open>
          <summary style={{ ...quiet, cursor: 'pointer' }}>{`Edits (${lines.length})`}</summary>
          <ul aria-label="Edits" style={{ listStyle: 'none', margin: '4px 0 0', padding: 0, display: 'grid', gap: 2 }}>
            {lines.map((l) => (
              <li key={l.from} style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
                <code style={{ fontFamily: 'var(--font-mono)', fontSize: 12, flex: 1, minWidth: 0, overflowWrap: 'anywhere' }}>{l.text}</code>
                <Button type="button" size="sm" variant="ghost" aria-label={`Remove ${l.text}`} onClick={() => onEdit(removeLine(ctx.query, l))}>Remove</Button>
              </li>
            ))}
          </ul>
          <Button type="button" style={{ marginTop: 4 }} size="sm" variant="ghost" onClick={onUndo}>Undo the last change</Button>
        </details>
      )}
      {asking && (
        <ModalDialog className="jx-modal sol-dialog" title="Send messages again?" onClose={() => setAsking(null)}>
          <p style={{ marginTop: 0 }}>
            {`A replay will send these messages more than once: ${asking.count} in this session, and the same steps in every other one. `
              + 'A consumer may treat them as duplicates.'}
          </p>
          <pre style={{ fontFamily: 'var(--font-mono)', fontSize: 12, whiteSpace: 'pre-wrap' }}>{previewOf(ctx.query, asking.edit)}</pre>
          <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
            <Button type="button" size="sm" onClick={() => setAsking(null)}>Cancel</Button>
            <Button type="button" size="sm" variant="primary" onClick={() => { onEdit(asking.edit); setAsking(null) }}>Send again</Button>
          </div>
        </ModalDialog>
      )}
    </div>
  )
}
