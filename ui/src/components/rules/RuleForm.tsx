import { useState, type KeyboardEvent } from 'react'
import { StreamCombobox } from '../stream/StreamCombobox'
import { FIELD_TYPES, type FieldType, type LabelFrom, type NewRule, type RuleSource } from '../../lib/ruleDraft'
import { SOURCES, type RuleIssue, type RuleKind } from '../../lib/ruleKinds'
import { Button } from '../../design/primitives'

export interface RuleFormOptions {
  /** `source: value` suggestions (normalised field paths). */
  valuePaths: string[]
  /** `source: header` suggestions for the typed text. */
  headerKeys(q: string, signal: AbortSignal): Promise<string[]>
  /** Cache scope of the header suggestions (the topic). */
  scope: string
}

export const EMPTY_RULE: NewRule = { name: null, source: 'value', expression: '' }

const LABEL_FROM: { value: LabelFrom; label: string }[] = [
  { value: 'literal', label: 'literal label' }, { value: 'value', label: 'from the extracted value' },
  { value: 'firstKey', label: 'first object key' },
]

/** Spec 5.3: the inline editor of one rule (and the add row); Enter applies, Escape cancels. */
export function RuleForm({ kind, initial, submitLabel, options, lockedType = false, onSubmit, onCancel, idPrefix, issues = [] }: {
  kind: RuleKind
  initial: NewRule
  submitLabel: string
  options: RuleFormOptions
  lockedType?: boolean
  onSubmit(rule: NewRule): void
  onCancel?(): void
  idPrefix: string
  /**
   * This rule's issues: the matching fields are marked `aria-invalid`, and a field is described by the issue lines whose
   * `lineId` is given (the lines the caller renders), so a screen reader reads the message on the field.
   */
  issues?: (RuleIssue & { lineId?: string })[]
}) {
  // Indexed fields always have a type: the select shows `string` when none is set, so that is what is submitted.
  const [rule, setRule] = useState<NewRule>(kind.id === 'fields' ? { ...initial, type: initial.type ?? 'string' } : initial)
  const invalid = (field: RuleIssue['field']) => issues.some(i => i.field === field && i.severity === 'error') || undefined
  const describedBy = (field: RuleIssue['field']) =>
    issues.filter(i => i.field === field && i.lineId).map(i => i.lineId).join(' ') || undefined
  const set = (patch: Partial<NewRule>) => setRule(r => ({ ...r, ...patch }))
  const submit = (expression = rule.expression) => onSubmit({ ...rule, expression: rule.source === 'key' ? null : expression })
  const keys = (e: KeyboardEvent) => {
    if (e.key === 'Enter') {
      e.preventDefault()
      submit()
    } else if (e.key === 'Escape' && onCancel) {
      e.preventDefault()
      onCancel()
    }
  }
  const nameLabel = kind.id === 'fields' ? 'Name' : kind.id === 'tagging' ? 'Label' : 'Name'
  const showName = kind.id !== 'tagging' || (rule.labelFrom ?? 'literal') === 'literal'
  const firstKey = kind.id === 'tagging' && rule.labelFrom === 'firstKey'
  const prefixLabel = idPrefix === 'new' ? `New ${kind.noun} ` : ''
  // A picked suggestion only fills the expression, in the add row and the inline editor alike: Enter on the text,
  // Add or Apply commits it.
  const onPick = (v: string) => set({ expression: v })
  return (
    <form className="rl-form" onSubmit={e => { e.preventDefault(); submit() }}>
      {showName && (
        <span className="rl-field"><span aria-hidden="true">{nameLabel}</span>
          <input aria-label={idPrefix === 'new' ? `New ${kind.noun} ${nameLabel.toLowerCase()}` : nameLabel}
            aria-invalid={invalid('name')} aria-describedby={describedBy('name')} value={rule.name ?? ''} placeholder={kind.id === 'entity' ? 'optional' : ''} onKeyDown={keys}
            onChange={e => set({ name: e.target.value })} />
        </span>
      )}
      {kind.id === 'tagging' && (
        <span className="rl-field"><span aria-hidden="true">Label from</span>
          <select aria-label={`${prefixLabel}label from`} aria-invalid={invalid('labelFrom')} aria-describedby={describedBy('labelFrom')} value={rule.labelFrom ?? 'literal'} onKeyDown={keys}
            onChange={e => {
              const labelFrom = e.target.value as LabelFrom
              set(labelFrom === 'firstKey' ? { labelFrom, source: 'value', expression: null, name: null }
                : labelFrom === 'value' ? { labelFrom, name: null } : { labelFrom })
            }}>
            {LABEL_FROM.map(o => <option key={o.value} value={o.value}>{o.label}</option>)}
          </select>
        </span>
      )}
      <span className="rl-field"><span aria-hidden="true">Source</span>
        <select aria-label={idPrefix === 'new' ? `New ${kind.noun} source` : 'Source'} aria-invalid={invalid('source')} aria-describedby={describedBy('source')} value={rule.source} disabled={firstKey}
          onKeyDown={keys} onChange={e => set({ source: e.target.value as RuleSource })}>
          {SOURCES.map(s => <option key={s} value={s}>{s}</option>)}
        </select>
      </span>
      {rule.source === 'value' && !firstKey && (
        <span className="rl-field"><span aria-hidden="true">JSONPath</span>
          <StreamCombobox label={idPrefix === 'new' ? `New ${kind.noun} expression` : 'Expression'} value={rule.expression ?? ''}
            placeholder="$.a.b" size={28} invalid={invalid('expression')} describedBy={describedBy('expression')} onCancel={onCancel}
            onChange={t => set({ expression: t })} onCommit={v => { set({ expression: v }); submit(v) }} onPick={onPick}
            localOptions={t => options.valuePaths.filter(p => p.toLowerCase().includes(t.toLowerCase())).slice(0, 50).map(value => ({ value }))} />
        </span>
      )}
      {rule.source === 'header' && (
        <span className="rl-field"><span aria-hidden="true">Header</span>
          <StreamCombobox label={idPrefix === 'new' ? `New ${kind.noun} expression` : 'Expression'} value={rule.expression ?? ''}
            placeholder="header name" size={24} invalid={invalid('expression')} describedBy={describedBy('expression')} onCancel={onCancel}
            onChange={t => set({ expression: t })} onCommit={v => { set({ expression: v }); submit(v) }} onPick={onPick}
            suggest={(t, signal) => options.headerKeys(t, signal).then(keysFound => keysFound.map(value => ({ value })))}
            suggestKey={['rule-editor', 'header-keys', options.scope]} />
        </span>
      )}
      {rule.source === 'key' && <span className="rl-expr">(the key)</span>}
      {kind.id === 'fields' && (
        <span className="rl-field"><span aria-hidden="true">Type</span>
          <select aria-label={idPrefix === 'new' ? 'New field type' : 'Type'} aria-invalid={invalid('type')} aria-describedby={describedBy('type')} value={rule.type ?? 'string'} disabled={lockedType}
            title={lockedType ? "A field's type can't change (it would break its statistics); add a new name instead" : undefined}
            onKeyDown={keys} onChange={e => set({ type: e.target.value as FieldType })}>
            {FIELD_TYPES.map(t => <option key={t} value={t}>{t}</option>)}
          </select>
        </span>
      )}
      <Button type="submit" size="sm" variant={onCancel ? 'primary' : 'secondary'}>{submitLabel}</Button>
      {onCancel && <Button type="button" size="sm" variant="ghost" onClick={onCancel}>Cancel</Button>}
    </form>
  )
}
