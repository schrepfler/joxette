// The form for a recipe's blanks: the line it will add to the query, and how many entities would stay.
import { useEffect, useId, useRef, useState, type KeyboardEvent } from 'react'
import type { SolHints, SolRecipe } from '../../api/client'
import { eventsOfTag, fieldNames, fieldValues, valueText } from '../sol-hints'
import { btn } from './buttonStyles'
import { stepKey } from './followStep'
import { numberText } from './groupRows'
import { applyChanges, STALE_REASON, type RecipeClick } from './menuShared'
import { DURATION_HINT, parseParam } from './solParams'
import { decimalText, isRefusal, nameElement, solString, type ElementRef, type SolEdit } from './solEdits'
import { blanks, fillRecipe, PLACEHOLDER, recipeLabel, stepsBefore, type Fill } from './solRecipes'
import { parseDuration } from './TimingPanel'
import { useRemaining, type Remaining, type RemainingScan } from './useRemaining'

export const FIELD_HINT = 'Use a field name such as address.city'
const OPERATORS = ['=', '!=', '>', '>=', '<', '<=']

/** A field SOL can write after `A[0].`: names joined by dots, each with positions of a list if need be. */
const SEGMENT = String.raw`[^\s()\[\]{},.^*+?/=<>\-|:'!$][^\s()\[\]{},.^*+?/=<>\-|:'!]*`
const FIELD = new RegExp(String.raw`^${SEGMENT}(\.${SEGMENT}|\[-?\d+\])*$`)
// the lexer reads `1.5` as one number, not as two names
const isField = (text: string) => FIELD.test(text) && !/(^|\.)\d+\.\d/.test(text)

/** The events of the step `el`; null when that can't be told. */
function eventsOfStep(query: string, el: ElementRef): string[] | null {
  const named = nameElement(query, el)
  return isRefusal(named) ? null : eventsOfTag(applyChanges(query, named.changes).text, named.tag!)
}

type Placeholder = SolRecipe['placeholders'][number]

/** A `.field` and its operator at the end of the text before a value, and the tag it is read from. */
const COMPARED = /(\{\{[^}]*\}\}|\w+)\s*(?:\[-?\d+\]\s*)?\.\s*(\{\{[^}]*\}\}|[^\s=<>!{}]+)\s*(?:\{\{[^}]*\}\}|[=<>!]+)\s*$/

/** The blank a template part is, or null. */
const blankName = (part: string): string | null => new RegExp(PLACEHOLDER.source).exec(part)?.[1] ?? null

/** What a `field` or `value` blank is about, as the template writes it: the step's tag blank and the field. */
function comparedWith(template: string, p: Placeholder): { tag: string | null; field: string | null } {
  const at = [...template.matchAll(PLACEHOLDER)].find((m) => m[1] === p.name)?.index ?? 0
  const before = template.slice(0, at)
  if (p.type === 'field') {
    const tag = /(\{\{[^}]*\}\})\s*(?:\[-?\d+\]\s*)?\.\s*$/.exec(before)
    return { tag: tag && blankName(tag[1]), field: null }
  }
  const m = COMPARED.exec(before)
  return m ? { tag: blankName(m[1]), field: m[2] } : { tag: null, field: null }
}

export interface RecipePanelProps {
  recipe: SolRecipe
  /** The click's target is where the step is in `query`. */
  click: RecipeClick
  query: string
  hints?: SolHints
  scan: RemainingScan
  /** The query was edited and the step isn't found in it yet: nothing is added or counted. */
  stale?: boolean
  onAdd(edit: SolEdit): void
  onCancel(): void
}

export function RecipePanel({ recipe, click, query, hints, scan, stale = false, onAdd, onCancel }: RecipePanelProps) {
  const fields = blanks(recipe)
  const steps = click.target === null ? [] : stepsBefore(query, click.target)
  const [typed, setTyped] = useState<Record<string, string>>({})
  /** The step chosen for each tag blank, by what doesn't move with the text. */
  const [chosen, setChosen] = useState<Record<string, string | null>>(() => Object.fromEntries(fields
    .filter((p) => p.type === 'tag').map((p) => [p.name, steps.length > 0 ? stepKey(query, steps[0]) : null])))
  const id = useId()
  const rootRef = useRef<HTMLFormElement>(null)
  useEffect(() => {
    rootRef.current?.querySelector<HTMLElement>('input, select')?.focus()
  }, [])

  const stepOf = (name: string): ElementRef | undefined => steps.find((s) => stepKey(query, s) === chosen[name])
  const gone = !stale && Object.entries(chosen).some(([name, key]) => key !== null && !stepOf(name))
  useEffect(() => {
    if (gone) onCancel()
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [gone])

  const textOf = (p: Placeholder): string => typed[p.name]
    ?? (p.type !== 'operator' ? '' : fields[fields.indexOf(p) + 1]?.type === 'duration' ? '>' : '=')

  /** The events of the step a `field` or `value` blank reads, and the field a `value` is compared with. */
  const context = (p: Placeholder): { events: string[] | null; field: string } => {
    const { tag, field } = comparedWith(recipe.template, p)
    const el = tag !== null && tag !== 'target' ? stepOf(tag)
      : click.target !== null && typeof click.target !== 'string' ? click.target : undefined
    const events = el ? eventsOfStep(query, el) : click.event !== null ? [click.event] : null
    // a template that doesn't show which field: the last one asked for
    const name = field === null
      ? fields.slice(0, fields.indexOf(p)).reverse().find((f) => f.type === 'field')?.name : blankName(field)
    return { events, field: name ? (typed[name] ?? '').trim() : field ?? '' }
  }

  /** The SOL for a blank, or why it can't be written. */
  const read = (p: Placeholder): { fill: ElementRef | string } | { problem: string } => {
    const text = textOf(p)
    const empty = { problem: `Fill in ${p.name}` }
    switch (p.type) {
      case 'tag': {
        const el = stepOf(p.name)
        return el ? { fill: el } : empty
      }
      case 'field':
        return isField(text.trim()) ? { fill: text.trim() } : { problem: FIELD_HINT }
      case 'operator': return { fill: text }
      case 'value': {
        const { events, field } = context(p)
        return text === '' ? empty : { fill: valueText(hints, events, field, text) }
      }
      case 'duration':
        // written as typed, as the Timing panel does
        return parseDuration(text) === null ? { problem: DURATION_HINT } : { fill: text.replace(/\s/g, '') }
      case 'number': {
        const read = parseParam({ name: p.name, type: 'number', default: 0 }, text)
        if ('problem' in read) return read
        const n = read.value as number
        return Number.isInteger(n) && !Number.isSafeInteger(n)
          ? { problem: `Use a number up to ${Number.MAX_SAFE_INTEGER}` }
          : { fill: Number.isInteger(n) ? String(n) : decimalText(n) }
      }
      default: return text === '' ? empty : { fill: solString(text) }
    }
  }

  const fill: Fill = {}
  let problem: string | null = stale ? STALE_REASON : null
  for (const p of fields) {
    const got = read(p)
    if ('fill' in got) fill[p.name] = got.fill
    else problem ??= got.problem
  }
  const edit = problem === null ? fillRecipe(query, recipe, click, fill) : null
  if (edit && isRefusal(edit)) problem = edit.refused
  const ready = edit && !isRefusal(edit) ? edit : null
  // the appended line is the last change; those before it name the steps
  const line = ready?.changes.at(-1)!.insert.trim()
  const counted = useRemaining(scan, ready ? applyChanges(query, ready.changes).text : null)

  const title = recipeLabel(recipe, query, click).replace(/…$/, '')
  const add = () => { if (ready) onAdd(ready) }
  const onKeyDown = (e: KeyboardEvent) => {
    if (e.key === 'Escape') {
      e.stopPropagation()
      onCancel()
    } else if (e.key === 'Enter' && !(e.target instanceof HTMLButtonElement) && !e.nativeEvent.isComposing) {
      e.preventDefault()
      add()
    }
  }
  const set = (name: string, value: string) => setTyped((t) => ({ ...t, [name]: value }))
  const mono = { fontFamily: 'var(--font-mono)' } as const

  const control = (p: Placeholder) => {
    if (p.type === 'tag') {
      const names = steps.map((s) => s.label!)
      return (
        <select value={chosen[p.name] ?? ''} onChange={(e) => setChosen((c) => ({ ...c, [p.name]: e.target.value }))} style={mono}>
          {steps.map((s, i) => {
            const before = names.slice(0, i).filter((n) => n === names[i]).length
            const shared = names.filter((n) => n === names[i]).length > 1
            return <option key={s.sourceStart} value={stepKey(query, s)!}>{shared ? `${names[i]} (${before + 1})` : names[i]}</option>
          })}
        </select>
      )
    }
    if (p.type === 'operator') {
      return (
        <select value={textOf(p)} onChange={(e) => set(p.name, e.target.value)} style={mono}>
          {OPERATORS.map((o) => <option key={o} value={o}>{o}</option>)}
        </select>
      )
    }
    let options: string[] | null = null
    if (p.type === 'field') options = fieldNames(hints, context(p).events).filter(isField)
    if (p.type === 'value') {
      const { events, field } = context(p)
      options = fieldValues(hints, events, field)
    }
    const list = options === null ? undefined : `${id}-${p.name}`
    return (
      <>
        <input value={textOf(p)} onChange={(e) => set(p.name, e.target.value)} list={list}
          autoComplete="off" spellCheck={false} style={mono} />
        {options !== null && <datalist id={list}>{options.map((o) => <option key={o} value={o} />)}</datalist>}
      </>
    )
  }

  return (
    <form ref={rootRef} role="dialog" aria-label={title} onKeyDown={onKeyDown} onSubmit={(e) => e.preventDefault()}
      style={{ background: 'var(--surface-paper)', border: '1px solid var(--rule)', padding: 12, display: 'grid', gap: 8, maxWidth: 360 }}>
      <div style={{ color: 'var(--ink-secondary)', fontSize: 12 }}>{title}</div>
      {fields.map((p) => (
        <label key={p.name} style={{ display: 'grid', gap: 2 }}>
          <span>{p.name}</span>
          {control(p)}
        </label>
      ))}
      {line !== undefined && <code data-testid="recipe-line" style={{ ...mono, color: 'var(--ink-primary)' }}>{line}</code>}
      {problem !== null && (
        <div data-testid="recipe-problem" id={`${id}-problem`} style={{ color: 'var(--signal-error-ink)', fontSize: 12 }}>{problem}</div>
      )}
      <div role="status" data-testid="recipe-effect" style={{ color: 'var(--ink-secondary)', fontSize: 12 }}>{effectText(counted)}</div>
      <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
        <button type="button" style={btn} onClick={onCancel}>Cancel</button>
        <button type="button" style={btn} disabled={!ready} aria-describedby={problem !== null ? `${id}-problem` : undefined}
          onClick={add}>Add</button>
      </div>
    </form>
  )
}

function effectText(counted: Remaining): string {
  if (counted === null) return ''
  if (counted === 'loading') return 'Counting…'
  if (counted === 'failed') return "Couldn't count the entities"
  const { remaining, scanned, hasMore } = counted
  if (scanned === 0) return ''
  return `${numberText(remaining)} of ${hasMore ? 'the first ' : ''}${numberText(scanned)} entities stay`
}
