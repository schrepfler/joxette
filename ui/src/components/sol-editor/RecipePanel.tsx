// The form for a recipe's blanks: the line it will add to the query, and how many entities would stay.
import { Fragment, useEffect, useId, useRef, useState, type KeyboardEvent } from 'react'
import type { SolHints, SolRecipe } from '../../api/client'
import { fieldNames, fieldValues, mayBeNumber, valueText } from '../sol-hints'
import { Button } from '../../design/primitives'
import { stepKey } from './followStep'
import { numberText } from './groupRows'
import { applyChanges, STALE_REASON, type RecipeClick } from './menuShared'
import { blankName, comparedWith, eventsOfStep, FIELD_HINT, isField } from './recipeBlanks'
import { DURATION_HINT } from './solParams'
import { isRefusal, numberLiteral, solString, type ElementRef, type SolEdit } from './solEdits'
import { blanks, fillRecipe, formReason, namesSteps, recipeLabel, stepsBefore, type Fill } from './solRecipes'
import { parseDuration } from './TimingPanel'
import { useRemaining, type Remaining, type RemainingScan } from './useRemaining'

const OPERATORS = ['=', '!=', '>', '>=', '<', '<=']

type Placeholder = SolRecipe['placeholders'][number]

export interface RecipePanelProps {
  recipe: SolRecipe
  /** The click's target is where the step is in `query`. */
  click: RecipeClick
  query: string
  hints?: SolHints
  scan: RemainingScan
  /** The query was edited and the click's step isn't found in it yet: a recipe that names steps adds and counts nothing. */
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
  /** Until something is typed or picked, an empty blank is not yet a mistake. */
  const [edited, setEdited] = useState(false)
  /** The value blanks whose number is meant as a text, where the field's type isn't known. */
  const [asText, setAsText] = useState<Record<string, boolean>>({})
  const id = useId()
  const rootRef = useRef<HTMLFormElement>(null)
  useEffect(() => {
    rootRef.current?.querySelector<HTMLElement>('input, select')?.focus()
  }, [])

  const stepOf = (name: string): ElementRef | undefined => steps.find((s) => stepKey(query, s) === chosen[name])
  const blocked = stale && namesSteps(recipe)
  const gone = !blocked && Object.entries(chosen).some(([name, key]) => key !== null && !stepOf(name))
  useEffect(() => {
    if (gone) onCancel()
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [gone])

  const textOf = (p: Placeholder): string => typed[p.name]
    ?? (p.type !== 'operator' ? '' : fields[fields.indexOf(p) + 1]?.type === 'duration' ? '>' : '=')

  /** The events of the step a `field` or `value` blank reads, and the field a `value` is compared with. */
  const context = (p: Placeholder): { events: string[] | null; field: string } => {
    const { tag, field } = comparedWith(recipe.template, p)
    // the click's offsets are no use in a newer text
    const clicked = !stale && click.target !== null && typeof click.target !== 'string' ? click.target : undefined
    const el = tag !== null && tag !== 'target' ? stepOf(tag) : clicked
    const events = (el && eventsOfStep(query, el)) ?? (click.event !== null ? [click.event] : null)
    // a template that doesn't show which field: the last one asked for
    const name = field === null
      ? fields.slice(0, fields.indexOf(p)).reverse().find((f) => f.type === 'field')?.name : blankName(field)
    return { events, field: name ? (typed[name] ?? '').trim() : field ?? '' }
  }

  /** Whether to ask if the number in a `value` blank is one. */
  const unsure = (p: Placeholder): boolean => {
    if (p.type !== 'value') return false
    const { events, field } = context(p)
    return mayBeNumber(hints, events, field, textOf(p))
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
        if (unsure(p) && !asText[p.name]) return { fill: text.trim() }
        return text === '' ? empty : { fill: valueText(hints, events, field, text) }
      }
      case 'duration':
        // written as typed, as the Timing panel does
        return parseDuration(text) === null ? { problem: DURATION_HINT } : { fill: text.replace(/\s/g, '') }
      case 'number': {
        const written = numberLiteral(text)
        return 'sol' in written ? { fill: written.sol } : written
      }
      default: return text === '' ? empty : { fill: solString(text) }
    }
  }

  const fill: Fill = {}
  const chosenSteps = Object.keys(chosen).map(stepOf).filter((s) => s !== undefined)
  let problem = blocked ? STALE_REASON : formReason(recipe, query, click, chosenSteps)
  /** The blank `problem` is about, when it is about one. */
  let wrong: string | null = null
  for (const p of fields) {
    const got = read(p)
    if ('fill' in got) fill[p.name] = got.fill
    else if (problem === null) {
      problem = got.problem
      wrong = p.name
    }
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
  const set = (name: string, value: string) => {
    setTyped((t) => ({ ...t, [name]: value }))
    setEdited(true)
  }
  const marks = (name: string) => name !== wrong ? {}
    : { 'aria-invalid': edited || undefined, 'aria-describedby': `${id}-problem` }
  const mono = { fontFamily: 'var(--font-mono)' } as const

  const control = (p: Placeholder) => {
    if (p.type === 'tag') {
      const names = steps.map((s) => s.label!)
      return (
        <select {...marks(p.name)} className="jx-input-box" value={chosen[p.name] ?? ''} style={mono}
          onChange={(e) => {
            setChosen((c) => ({ ...c, [p.name]: e.target.value }))
            setEdited(true)
          }}>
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
        <select {...marks(p.name)} className="jx-input-box" value={textOf(p)} onChange={(e) => set(p.name, e.target.value)}
          style={mono}>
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
        <input {...marks(p.name)} className="jx-input-box" value={textOf(p)} onChange={(e) => set(p.name, e.target.value)} list={list}
          autoComplete="off" spellCheck={false} style={mono} />
        {options !== null && <datalist id={list}>{options.map((o) => <option key={o} value={o} />)}</datalist>}
      </>
    )
  }

  return (
    <form ref={rootRef} role="dialog" aria-label={title} onKeyDown={onKeyDown} onSubmit={(e) => e.preventDefault()}
      style={{
        background: 'var(--surface-paper)', border: '1px solid var(--rule)', padding: 12, display: 'grid', gap: 8, maxWidth: 360,
        gridTemplateColumns: 'minmax(0, 1fr)', overflowWrap: 'anywhere',
      }}>
      <div style={{ color: 'var(--ink-secondary)', fontSize: 12 }}>{title}</div>
      {fields.map((p) => (
        <Fragment key={p.name}>
          <label style={{ display: 'grid', gap: 2, gridTemplateColumns: 'minmax(0, 1fr)' }}>
            <span>{p.name}</span>
            {control(p)}
          </label>
          {unsure(p) && (
            <div role="radiogroup" aria-label={`${p.name} is a`} style={{ display: 'flex', gap: 12, fontSize: 12 }}>
              {(['Number', 'Text'] as const).map((kind) => (
                <label key={kind} style={{ display: 'flex', gap: 4, alignItems: 'center' }}>
                  <input type="radio" name={`${id}-${p.name}-kind`} checked={!!asText[p.name] === (kind === 'Text')}
                    onChange={() => setAsText((t) => ({ ...t, [p.name]: kind === 'Text' }))} />
                  {kind}
                </label>
              ))}
            </div>
          )}
        </Fragment>
      ))}
      {line !== undefined && <code data-testid="recipe-line" style={{ ...mono, color: 'var(--ink-primary)' }}>{line}</code>}
      {/* always there, so that a change is announced */}
      <div aria-live="polite" data-testid="recipe-problem" id={`${id}-problem`}
        style={{ color: wrong !== null && !edited ? 'var(--ink-secondary)' : 'var(--signal-error-ink)', fontSize: 12 }}>{problem}</div>
      <div role="status" data-testid="recipe-effect" style={{ color: 'var(--ink-secondary)', fontSize: 12 }}>{effectText(counted)}</div>
      <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end' }}>
        <Button type="button" size="sm" onClick={onCancel}>Cancel</Button>
        <Button type="button" size="sm" variant="primary" disabled={!ready} aria-describedby={problem !== null ? `${id}-problem` : undefined}
          onClick={add}>Add</Button>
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
