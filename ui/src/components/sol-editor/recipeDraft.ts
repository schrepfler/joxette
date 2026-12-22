// A menu, Timing or recipe edit as a recipe to save: the lines it appended, with what only makes sense in this query
// turned into blanks. Pure, like solRecipes.ts.
import { applyChanges, type RecipeClick } from './menuShared'
import {
  boundName, collapseEventTokens, isName, isRefusal, nameElement, patternEventTokens, patternsOf, RESERVED_DIMS, scanSol,
  statements, tagUses, unquoted, type ElementRef, type PatternEl, type SolEdit, type TextChange, type Tok,
} from './solEdits'
import { solDurationMs } from './solParams'
import { stepsBefore } from './solRecipes'

export interface DraftOption {
  key: string
  text: string
  type: 'event' | 'field' | 'value' | 'duration' | 'number' | 'string'
  on: boolean
  /** A blank whatever the user says: as written it would be read as one itself. */
  locked?: true
}
export interface RecipeDraft { options: DraftOption[]; build(on: ReadonlySet<string>): { template: string; appliesTo: string[] } }

/** A part of the lines that is or may be a blank: a step (`name` is the blank's), or what an option says. */
type Span = { start: number; end: number } & ({ name: string } | { option: DraftOption })

const BUILT_IN_FIELDS = new Set([...RESERVED_DIMS, 'split_count'])
const COMPARISONS = new Set(['=', '!=', '<', '>', '<=', '>='])
const EVENT_DIMS = new Set(['name', 'message_type'])
const BRACES = /\{\{|\}\}/

/** The changes that are not appended lines, when all they do is name steps of `before`. */
function onlyNames(before: string, changes: TextChange[]): boolean {
  const named = patternsOf(before).flat().filter((pe) => changes.some((c) => c.from === pe.start))
  const taken: string[] = []
  const expected: TextChange[] = []
  // as the edits name them: from last to first
  for (const pe of named.sort((a, b) => b.start - a.start)) {
    const made = nameElement(before, { kind: 'tag', label: null, sourceStart: pe.start, sourceEnd: pe.end }, taken)
    if (isRefusal(made)) return false
    taken.push(made.tag!)
    expected.push(...made.changes)
  }
  const written = (all: TextChange[]) => JSON.stringify(all.map((c) => [c.from, c.to, c.insert]).sort())
  return written(changes) === written(expected)
}

const elementAt = (patterns: PatternEl[][], el: ElementRef): [number, number] | null => {
  for (const [p, pattern] of patterns.entries()) {
    const e = pattern.findIndex((pe) => pe.start === el.sourceStart && pe.end === el.sourceEnd)
    if (e >= 0) return [p, e]
  }
  return null
}

/** The uses of steps of the query in `lines`, as blanks; null when one of them is a step the form can't offer. */
function stepSpans(before: string, named: string, lines: string, target: RecipeClick['target']): Span[] | null {
  const patterns = patternsOf(named)
  /** The name a step of `before` has in the edited text. */
  const nameOf = (el: ElementRef): string | null => {
    const at = elementAt(patternsOf(before), el)
    return at && boundName(patterns[at[0]][at[1]])
  }
  const element = typeof target === 'string' ? null : target
  const targetName = element && nameOf(element)
  const offered = new Set(element ? stepsBefore(before, element).map(nameOf) : [])
  // a `match` among the lines names steps of its own
  const local = new Set(patternsOf(lines).flat().map(boundName))
  const found = [...new Set(patterns.flat().map(boundName))]
    .filter((name): name is string => name !== null && !local.has(name))
    .flatMap((name) => tagUses(lines, name).map((t) => ({ name, start: t.start, end: t.end })))
    .sort((a, b) => a.start - b.start)
  const blanks = new Map<string, string>()
  for (const { name } of found) {
    if (name === targetName) blanks.set(name, 'target')
    else if (!offered.has(name)) return null
    else if (!blanks.has(name)) {
      const others = [...blanks.values()].filter((b) => b !== 'target').length
      blanks.set(name, others === 0 ? 'from' : `from${others + 1}`)
    }
  }
  return found.map((s) => ({ ...s, name: blanks.get(s.name)! }))
}

/** What of `lines` can be a blank besides the steps: the clicked event, fields, values, durations, numbers and texts. */
function optionSpans(lines: string, event: string | null): Span[] {
  const code = scanSol(lines).filter((t) => t.kind !== 'comment')
  const text = (i: number) => code[i]?.text
  const eventPositions = new Set([...patternEventTokens(lines), ...collapseEventTokens(lines)].map((t) => t.start))
  const spans: Span[] = []
  const options = new Map<string, DraftOption>()
  const add = (type: DraftOption['type'], written: string, start: number, end: number, field = '') => {
    const key = JSON.stringify([type, written, field])
    let option = options.get(key)
    if (!option) {
      const locked = BRACES.test(written)
      option = { key, type, text: written, on: locked || type === 'event', ...(locked ? { locked } : {}) }
      options.set(key, option)
    }
    spans.push({ start, end, option })
  }

  /** The field compared with what starts at `i`, when it is a field of the events. */
  const comparedField = (i: number): string | null => {
    if (!COMPARISONS.has(text(i - 1) ?? '')) return null
    const at = [...fields].reverse().find((f) => f.to === i - 2)
    return at ? at.field : null
  }
  /** `.name` chains: where they end (a token index) and what they say. */
  const fields: { to: number; field: string }[] = []
  let depth = 0
  for (let i = 0; i < code.length; i++) {
    const t = code[i]
    if (t.text === '[' || t.text === '{') depth++
    else if (t.text === ']' || t.text === '}') depth--
    else if (t.text === '.' && isName(code[i + 1])) {
      // the whole chain is one field: `address.city`, `items[0].sku`
      let to = i + 1
      for (;;) {
        if (text(to + 1) === '.' && isName(code[to + 2])) to += 2
        else if (text(to + 1) === '[') {
          while (to < code.length - 1 && text(to) !== ']') to++
        } else break
      }
      if (!BUILT_IN_FIELDS.has(code[i + 1].text)) {
        const field = lines.slice(code[i + 1].start, code[to].end)
        add('field', field, code[i + 1].start, code[to].end)
        fields.push({ to, field })
      }
      i = to
    } else if (depth > 0) {
      // an index or a quantifier
    } else if (eventPositions.has(t.start) || isEventText(t, i)) {
      if (event !== null && unquoted(t) === event) add('event', event, t.start, t.end)
    } else if (t.kind === 'string') {
      const field = comparedField(i)
      add(field === null ? 'string' : 'value', t.text, t.start, t.end, field ?? '')
    } else if (t.kind === 'number') {
      const plain = /^\d+(\.\d+)?$/.test(t.text)
      // the unit may be a word of its own: `5 min`
      const unit = plain && solDurationMs(t.text + (text(i + 1) ?? '')) !== null ? code[i + 1] : undefined
      const type = unit || solDurationMs(t.text) !== null ? 'duration' : plain ? 'number' : null
      const end = unit?.end ?? t.end
      // a sign is part of the literal
      const signed = text(i - 1) === '-' && (COMPARISONS.has(text(i - 2) ?? '') || ['(', ',', '*', '/', '+', '-'].includes(text(i - 2) ?? ''))
      const start = signed ? code[i - 1].start : t.start
      if (type) add(type, lines.slice(start, end), start, end)
      if (unit) i++
    }
  }
  return spans

  /** A quoted text that names an event: `'x' in SEQ.name`, `.name = 'x'`. */
  function isEventText(t: Tok, i: number): boolean {
    if (t.kind !== 'string') return false
    if (text(i + 1) === 'in' && text(i + 2) === 'SEQ' && text(i + 3) === '.' && EVENT_DIMS.has(text(i + 4) ?? '')) return true
    return COMPARISONS.has(text(i - 1) ?? '') && text(i - 3) === '.' && EVENT_DIMS.has(text(i - 2) ?? '')
  }
}

/** `lines` with the chosen spans written as blanks, numbered per type as they appear; `write` what goes in for one. */
function templateOf(lines: string, spans: Span[], on: ReadonlySet<string>, write = (blank: string) => blank): string {
  const names = new Map<string, string>()
  const counts = new Map<string, number>()
  let out = ''
  let at = 0
  for (const span of spans) {
    let blank: string
    if ('name' in span) blank = `{{${span.name}:tag}}`
    else {
      const { key, type, locked } = span.option
      if (!on.has(key) && !locked) continue
      let name = names.get(key)
      if (name === undefined) {
        const count = (counts.get(type) ?? 0) + 1
        counts.set(type, count)
        name = count === 1 ? type : `${type}${count}`
        names.set(key, name)
      }
      blank = `{{${name}:${type}}}`
    }
    out += lines.slice(at, span.start) + write(blank)
    at = span.end
  }
  return out + lines.slice(at)
}

/** Null when the edit can't be a recipe. `before` is the query the edit was applied to. */
export function draftOf(before: string, edit: SolEdit, click: RecipeClick): RecipeDraft | null {
  const appends = (c: TextChange) => c.from === before.trimEnd().length && c.to === before.length && c.insert.startsWith('\n')
  const appended = edit.changes.filter(appends)
  const rest = edit.changes.filter((c) => !appends(c))
  if (appended.length !== 1 || !onlyNames(before, rest)) return null
  const lines = appended[0].insert.slice(1)
  // a `param` line belongs at the top, and a `$name` needs one
  if (statements(lines, scanSol(lines)).some((st) => st.keyword === 'param')
    || scanSol(lines).some((t) => t.kind === 'word' && t.text.startsWith('$'))) return null

  const steps = stepSpans(before, applyChanges(before, rest).text, lines, click.target)
  if (steps === null) return null
  const spans = [...steps, ...optionSpans(lines, click.event)].sort((a, b) => a.start - b.start)
  const options = [...new Set(spans.flatMap((s) => ('option' in s ? [s.option] : [])))]
  // what stays as written must not read as a blank
  if (BRACES.test(templateOf(lines, spans, new Set(options.map((o) => o.key)), () => ''))) return null

  /** With the event written in, a line without steps still belongs on such an event: the place alone may not offer it. */
  const written = click.event !== null && steps.length === 0 ? [click.place, 'chip'] : [click.place]
  return {
    options,
    build: (on) => ({
      template: templateOf(lines, spans, on),
      appliesTo: options.some((o) => o.type === 'event' && (on.has(o.key) || o.locked)) ? ['chip'] : written,
    }),
  }
}

/** The server's ids are `[a-z][a-z0-9_-]*`; kept short, as they go into the recipe's URL. */
const MAX_ID = 64

export function recipeId(name: string, taken: ReadonlySet<string>): string {
  let base = name.normalize('NFD').replace(/\p{M}/gu, '').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '')
  if (base === '') base = 'recipe'
  if (/^\d/.test(base)) base = `recipe-${base}`
  // the built-ins' prefix is the server's
  if (base.startsWith('builtin-')) base = `my-${base}`
  const cut = (suffix: string) => `${base.slice(0, MAX_ID - suffix.length).replace(/-+$/, '')}${suffix}`
  let id = cut('')
  for (let i = 2; taken.has(id); i++) id = cut(`-${i}`)
  return id
}
