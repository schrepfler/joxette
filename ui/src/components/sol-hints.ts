// What the sampled field hints (`GET …/sol-hints`) add to the SOL editor: each event's fields and values in completion,
// and notes. They are a sample, so nothing here is an error, and without them completion is what it was.

import { pickedCompletion, type Completion } from '@codemirror/autocomplete'
import type { Diagnostic } from '@codemirror/lint'
import type { EditorView } from '@codemirror/view'
import type { SolFieldHint, SolHints } from '../api/client'
import {
  RESERVED_DIMS, decimalText, isName, numberLiteral, patternRange, patternTags, patternsOf, scanSol, solString, statements, unquoted, type Tok,
} from './sol-editor/solEdits'
import { parseParam, type SolParam } from './sol-editor/solParams'

/** The most fields the server lists per event: with as many, one that isn't listed may have been left out. */
const MAX_FIELDS = 100
/** Steps of a field name the server looks into. */
const MAX_DEPTH = 6
const MAX_VALUES = 20

/** `hints` when they say anything. */
export const usableHints = (hints: SolHints | undefined): SolHints | undefined => (hints?.events.length ? hints : undefined)

// --- the query text ----------------------------------------------------------------------

interface FieldRef { tag: string; index: string | null; field: string; start: number; end: number }

/** Every `Tag.field` and `Tag[n].field` of a query, event names in patterns left out. */
function fieldRefs(query: string): FieldRef[] {
  const refs: FieldRef[] = []
  for (const st of statements(query, scanSol(query))) {
    const toks = st.toks
    const word = (i: number) => toks[i]?.kind === 'ident' || toks[i]?.kind === 'word'
    /** The index of the `]` closing the `[` at `i`, or -1. */
    const closing = (i: number) => {
      for (let k = i + 1; k < toks.length && k < i + 7; k++) if (toks[k].text === ']') return k
      return -1
    }
    for (let i = st.keyword === 'match' ? patternRange(st)[1] : 1; i < toks.length; i++) {
      if (toks[i].kind !== 'ident' || toks[i - 1]?.text === '.') continue
      let dot = i + 1
      let index: string | null = null
      if (toks[dot]?.text === '[') {
        const close = closing(dot)
        if (close < 0) continue
        index = toks.slice(dot + 1, close).map((t) => t.text).join('')
        dot = close + 1
      }
      // a name on the next line is the next statement's, the field isn't typed yet
      const named = (d: number) => toks[d]?.text === '.' && word(d + 1) && !query.slice(toks[d].end, toks[d + 1].start).includes('\n')
      if (!named(dot)) continue
      let last = dot + 1
      let field = toks[last].text
      for (;;) {
        if (named(last + 1)) {
          field += `.${toks[last + 2].text}`
          last += 2
        } else if (toks[last + 1]?.text === '[' && closing(last + 1) > 0) {
          const close = closing(last + 1)
          field += toks.slice(last + 1, close + 1).map((t) => t.text).join('')
          last = close
        } else break
      }
      refs.push({ tag: toks[i].text, index, field, start: toks[i].start, end: toks[last].end })
    }
  }
  return refs
}

/** The field reference `pos` is in or at the end of. `index` is the text in the brackets after the tag. */
export function fieldAt(query: string, pos: number): { tag: string; index: string | null; field: string } | null {
  const ref = fieldRefs(query).find((r) => r.start <= pos && pos <= r.end)
  return ref ? { tag: ref.tag, index: ref.index, field: ref.field } : null
}

/** The tokens of every pattern element `tag(…)`. */
const elementsOf = (query: string, tag: string): Tok[][] => patternsOf(query).flat().map((pe) => pe.toks)
  .filter((toks) => toks[0].text === tag && toks[1]?.text === '(')

/** The events `tag` can match, from the patterns' text; null when that can't be told (`A()`, `A(^x)`, `SEQ`, no such tag…). */
export function eventsOfTag(query: string, tag: string): string[] | null {
  // `replace … with A(new)` gives the tag other events
  const replaced = statements(query, scanSol(query)).some((st) => st.keyword === 'replace'
    && st.toks.some((t, i) => t.text === tag && st.toks[i + 1]?.text === '('))
  const elements = elementsOf(query, tag)
  if (replaced || elements.length === 0) return null
  const events = new Set<string>()
  for (const toks of elements) {
    const inside = toks.slice(2, toks.findIndex((t) => t.text === ')'))
    if (!toks.some((t) => t.text === ')') || inside.length === 0) return null
    for (const [i, t] of inside.entries()) {
      if (i % 2 === 0 ? !isName(t) || t.unclosed : t.text !== '|' && t.text !== ',') return null
      if (i % 2 === 0) events.add(unquoted(t))
    }
  }
  return [...events]
}

/** Whether `tag` can stand for more than one event. */
function matchesMany(query: string, tag: string): boolean {
  if (['PREFIX', 'SUFFIX', 'SEQ'].includes(tag)) return true
  return elementsOf(query, tag).some((toks) => {
    const quantifier = toks.slice(toks.findIndex((t) => t.text === ')') + 1).map((t) => t.text).join('')
    return quantifier !== '' && quantifier !== '?' && !/^\{(?:\d*,)?[01]\}$/.test(quantifier)
  })
}

/**
 * The tokens of the expression `pos` is in, up to `pos`; null when it is in none. `condition`: it is a `filter`'s or a
 * `match`'s; the values a `combine` or `replace` writes are not told apart from their names, so they are none.
 */
function expressionBefore(query: string, pos: number): { toks: Tok[]; condition: boolean } | null {
  const before = query.slice(0, pos)
  const st = statements(before, scanSol(before)).at(-1)
  switch (st?.keyword) {
    case 'filter': return { toks: st.toks.slice(1), condition: true }
    case 'match': {
      const at = patternRange(st)[1]
      return at < st.toks.length ? { toks: st.toks.slice(at + 1), condition: true } : null
    }
    case 'set': {
      const at = st.toks.findIndex((t) => t.text === '=')
      return at < 0 ? null : { toks: st.toks.slice(at + 1), condition: false }
    }
    default: return null
  }
}

/** The engine's functions (ExpressionEvaluator) that answer only for a list, or for a tag. `EditorTemplatesTest` checks them. */
const LIST_FUNCTIONS = new Set(['sum', 'min', 'max', 'avg', 'any', 'all', 'unique', 'length'])
/** Those that give a list for a list and a value for a value: what is around them decides. */
const ELEMENTWISE_FUNCTIONS = new Set(['abs', 'is_nan', 'is_inf', 'least', 'greatest', 'coalesce'])
/** Words before a `(` that only groups. */
const NO_FUNCTION = new Set(['and', 'or', 'not', 'between', 'like', 'to'])

/** Whether the tag at `pos` must stand for one event: in a condition, but not in what takes a list. */
function wantsOneEvent(query: string, pos: number): boolean {
  const expression = expressionBefore(query, pos)
  if (!expression) return false
  const { toks, condition } = expression
  if (toks.at(-1)?.text === 'in') return false
  let depth = 0
  let commas = 0
  for (let i = toks.length - 1; i >= 0; i--) {
    const { text } = toks[i]
    if (text === ')') depth++
    else if (text === ',' && depth === 0) commas++
    else if (text === '(') {
      if (depth > 0) {
        depth--
        continue
      }
      const word = toks[i - 1]?.kind === 'ident' ? toks[i - 1].text : null
      const name = word?.toLowerCase() ?? ''
      if (word === 'in' || LIST_FUNCTIONS.has(name)) return false
      if (name === 'if' && commas === 0) return true
      const transparent = word === null || NO_FUNCTION.has(word) || name === 'if' || ELEMENTWISE_FUNCTIONS.has(name)
      if (!transparent) return condition
      if (toks[i - (word === null ? 1 : 2)]?.text === 'in') return false
      commas = 0
    }
  }
  return condition
}

// --- fields --------------------------------------------------------------------------------

type EventHints = SolHints['events'][number]

/** The hints of the events named, or all of them when none is known or `names` is null. */
function eventsNamed(hints: SolHints, names: string[] | null): EventHints[] {
  const known = hints.events.filter((e) => e.sampled > 0 && names?.includes(e.name))
  return known.length > 0 ? known : hints.events
}

/** The hints of the events `tag` can be, or all of them when that isn't clear. */
const eventsFor = (hints: SolHints, query: string, tag: string): EventHints[] => eventsNamed(hints, eventsOfTag(query, tag))

interface MergedField { name: string; kind: string; indexed: boolean; present: number }

/** The fields of `events`, one several have once, most present first. */
function mergedFields(events: EventHints[]): MergedField[] {
  const sampled = events.reduce((n, e) => n + e.sampled, 0)
  const byName = new Map<string, { kinds: Set<string>; indexed: boolean; messages: number }>()
  for (const e of events) {
    for (const f of e.fields) {
      const m = byName.get(f.name) ?? { kinds: new Set(), indexed: false, messages: 0 }
      byName.set(f.name, m)
      m.kinds.add(f.kind)
      m.indexed ||= f.indexed
      m.messages += f.present * e.sampled
    }
  }
  return [...byName].map(([name, m]) => ({
    name, kind: m.kinds.size === 1 ? [...m.kinds][0] : 'mixed', indexed: m.indexed, present: sampled > 0 ? m.messages / sampled : 0,
  })).sort((a, b) => b.present - a.present)
}

function percent(present: number): string {
  const p = Math.round(present * 100)
  return present > 0 && p === 0 ? '<1%' : `${p === 100 && present < 1 - 1e-9 ? 99 : p}%`
}

const fieldDetail = (f: MergedField): string =>
  f.indexed ? `${f.kind} · indexed` : f.present > 0 ? `${f.kind} · ${percent(f.present)}` : f.kind

/** Fields every event has besides `dt` and `pace`, which completion offers anyway. */
const BUILT_IN: Completion[] = Object.entries({
  name: 'event name', ts: 'event time', topic: 'source topic', partition: 'source partition', offset: 'source offset',
  recorded_at: 'time recorded', key: 'message key', entity_id: 'entity id', message_type: 'message type',
}).map(([label, detail]) => ({ label, type: 'property', detail }))

/**
 * Completions after `tag.` or `tag[index].`: `timing` and the other built-in fields, and the fields of the tag's events.
 * In a condition a tag without an index gets one, since its field would be a list. `tagEnd`: the offset after the tag's name;
 * `from`: where the field starts. `today`: the names known without hints, for an event that may have more fields than listed.
 */
export function hintedFields(
  hints: SolHints, query: string, ref: { tag: string; tagStart: number; tagEnd: number; index: string | null; from: number }, timing: Completion[],
  today: Completion[],
): Completion[] {
  const events = eventsFor(hints, query, ref.tag)
  const fields = mergedFields(events).map((f, rank): Completion => ({
    // the rank only orders equal matches: how well the typed text fits comes first
    label: f.name, type: 'property', detail: fieldDetail(f), boost: 3 - rank / 1000,
  }))
  const listed = new Set([...timing, ...fields, ...BUILT_IN].map((c) => c.label))
  const more = events.some((e) => e.fields.length >= MAX_FIELDS)
    ? today.filter((c) => !listed.has(c.label)).map((c) => ({ ...c, boost: 0 })) : []
  const all = [...timing, ...fields, ...more, ...BUILT_IN]
  if (ref.index !== null || ref.tag === 'SEQ' || !wantsOneEvent(query, ref.tagStart)) return all
  const back = ref.from - ref.tagEnd // offsets may have moved by the time one is picked
  const at = (index: string) => (view: EditorView, picked: Completion, from: number, to: number) => {
    view.dispatch({
      changes: [{ from: from - back, insert: `[${index}]` }, { from, to, insert: picked.label }],
      selection: { anchor: from + index.length + 2 + picked.label.length },
      scrollIntoView: true, userEvent: 'input.complete', annotations: pickedCompletion.of(picked),
    })
  }
  if (!matchesMany(query, ref.tag)) return all.map((c) => ({ ...c, apply: at('0') }))
  return all.flatMap((c) => [
    { ...c, displayLabel: `${ref.tag}[0].${c.label}`, apply: at('0') },
    { ...c, displayLabel: `${ref.tag}[-1].${c.label}`, apply: at('-1'), boost: (c.boost ?? 0) - 0.0005 },
  ])
}

// --- values --------------------------------------------------------------------------------

const MAX_LONG = 2n ** 63n - 1n

/** A sampled value as SOL text that equals it; null when there is none. */
export function hintValue(kind: SolFieldHint['kind'], value: string | number | boolean): string | null {
  if (typeof value === 'boolean') return String(value)
  if (typeof value === 'number') {
    // a larger integer was rounded when the answer was read
    if (Number.isInteger(value)) return Number.isSafeInteger(value) ? String(value) : null
    return Number.isFinite(value) ? decimalText(value) : null
  }
  if ((kind === 'number' || kind === 'mixed') && /^-?\d{16,}$/.test(value)) {
    // an integer JSON numbers can't hold, or a text of digits; SOL's minus would round it
    return kind === 'number' && !value.startsWith('-') && BigInt(value) <= MAX_LONG ? value : null
  }
  return kind === 'number' ? null : solString(value)
}

/** Tokens a comparison's operand can follow. */
const OPENS_OPERAND = new Set(['(', ',', 'and', 'or', 'not'])

/** The field whose value is written at `pos`: after `A[0].plan =`, `!=` or in the list of an `in`. */
function comparedField(query: string, pos: number): FieldRef | null {
  const toks = expressionBefore(query, pos)?.toks
  if (!toks) return null
  let op = toks.length - 1
  if (toks[op]?.text === ',' || toks[op]?.text === '(') {
    let depth = 0
    if (toks[op].text === ',') op--
    for (; op >= 0 && (depth > 0 || toks[op].text !== '('); op--) {
      if (toks[op].text === ')') depth++
      else if (toks[op].text === '(') depth--
    }
    op--
    if (toks[op]?.text !== 'in') return null
  } else if (toks[op]?.text !== '=' && toks[op]?.text !== '!=') return null
  const ref = op > 0 ? fieldRefs(query.slice(0, pos)).find((r) => r.end === toks[op - 1].end) : undefined
  // without an index it is a list, which equals no value
  if (!ref || ref.tag === 'MATCHED' || ref.index === null || !/^-?\d+$/.test(ref.index)) return null
  const before = toks.findIndex((t) => t.start === ref.start) - 1
  return before < 0 || OPENS_OPERAND.has(toks[before].text) ? ref : null
}

export interface HintedValues {
  /** Where the value starts. */
  from: number
  /** Labels are SOL text; `raw` ones are the text itself, for a cursor inside quotes. */
  options: Completion[]
}

/** The common values of the field compared at `pos`; `quoted` when `pos` is right after an opening quote. */
export function hintedValues(hints: SolHints, query: string, pos: number, quoted = false): HintedValues | null {
  const from = quoted ? pos : pos - /-?[\w$.]*$/.exec(query.slice(0, pos))![0].length
  const ref = comparedField(query, quoted ? pos - 1 : from)
  if (!ref) return null
  const counts = new Map<string, { label: string; count: number }>()
  let messages = 0
  for (const e of eventsFor(hints, query, ref.tag)) {
    const f = e.fields.find((x) => x.name === ref.field)
    if (!f) continue
    messages += Math.round(f.present * e.sampled)
    for (const v of f.values) {
      const sol = hintValue(f.kind, v.value)
      if (sol === null || (quoted && !sol.startsWith("'"))) continue
      const seen = counts.get(sol) ?? { label: quoted ? String(v.value) : sol, count: 0 }
      counts.set(sol, { ...seen, count: seen.count + v.count })
    }
  }
  const options = [...counts.values()].sort((a, b) => b.count - a.count).slice(0, MAX_VALUES)
    .map((v, rank): Completion => ({ label: v.label, type: 'constant', detail: `${v.count} of ${messages}`, boost: 6 - rank / 1000 }))
  return options.length > 0 ? { from, options } : null
}

// --- recipe blanks -------------------------------------------------------------------------

/** The fields of the events named (`null` = every event), most present first. */
export function fieldNames(hints: SolHints | undefined, events: string[] | null): string[] {
  return hints ? mergedFields(eventsNamed(hints, events)).map((f) => f.name) : []
}

/** A field's common values as they are typed (a text without quotes), most common first. */
export function fieldValues(hints: SolHints | undefined, events: string[] | null, field: string): string[] {
  if (!hints) return []
  const counts = new Map<string, number>()
  for (const e of eventsNamed(hints, events)) {
    const f = e.fields.find((x) => x.name === field)
    for (const v of f?.values ?? []) {
      const sol = hintValue(f!.kind, v.value)
      if (sol === null) continue
      const text = typeof v.value === 'number' ? sol : String(v.value)
      counts.set(text, (counts.get(text) ?? 0) + v.count)
    }
  }
  return [...counts].sort((a, b) => b[1] - a[1]).slice(0, MAX_VALUES).map(([text]) => text)
}

/** Whether `text` is a number SOL reads as it is written: no exponent, and no integer it would round or refuse. */
function isSolNumber(text: string): boolean {
  if (!/^-?\d+(\.\d+)?$/.test(text)) return false
  if (text.includes('.')) return true
  return text.startsWith('-') ? Number.isSafeInteger(Number(text)) : BigInt(text) <= MAX_LONG
}

const kindOf = (hints: SolHints | undefined, events: string[] | null, field: string) =>
  hints && mergedFields(eventsNamed(hints, events)).find((f) => f.name === field)?.kind

/** Whether `typed` reads as a number while the hints can't say if `field` holds numbers. A leading 0 means a text. */
export function mayBeNumber(hints: SolHints | undefined, events: string[] | null, field: string, typed: string): boolean {
  const kind = kindOf(hints, events, field)
  const text = typed.trim()
  return (!kind || kind === 'mixed') && isSolNumber(text) && !/^-?0\d/.test(text)
}

/** `typed` as SOL: a number or a boolean when the hints say the field is one and it reads as one, else a text. */
export function valueText(hints: SolHints | undefined, events: string[] | null, field: string, typed: string): string {
  const kind = kindOf(hints, events, field)
  const text = typed.trim()
  if (kind === 'number') {
    // kept as typed where SOL reads it: an integer past 2^53 would be rounded on the way
    if (isSolNumber(text)) return text
    // digits alone that SOL can't hold stay a text
    const written = /^-?\d+$/.test(text) ? null : numberLiteral(text)
    if (written && 'sol' in written) return written.sol
  }
  if (kind === 'boolean' && /^(true|false)$/i.test(text)) return text.toLowerCase()
  return solString(typed)
}

// --- parameters ---------------------------------------------------------------------------

const COMPARISONS = new Set(['=', '!=', '<', '>', '<=', '>='])
const ONE_EVENT = /^-?\d+$/

/** The indices of the `=` in a statement that give a name a value instead of comparing. */
function assignments({ keyword, toks }: { keyword: string; toks: Tok[] }): Set<number> {
  const found = new Set<number>()
  if (keyword !== 'set' && keyword !== 'combine' && keyword !== 'replace') return found
  let depth = 0
  let target = keyword !== 'replace' // a name to give a value is next
  toks.forEach(({ text }, i) => {
    if (text === '(') depth++
    else if (text === ')') depth--
    else if (depth > 0) return
    else if (text === 'dims' || (text === ',' && keyword !== 'set')) target = true
    else if (text === '=' && target) {
      found.add(i)
      target = false
    }
  })
  return found
}

/**
 * The field the parameter `name` is compared with: by an operator on either side, in the list of an `in`, or as
 * `$name in A.plan`, which looks for it among every event's value. Null when there is none or there are several, and where
 * the two aren't compared as they are (`A[0].n = $x + 1`, `max(A.n) > $x`). `A.plan = $name` isn't one either: a list equals
 * no value. Nor are the sequence's own fields, which no event has.
 */
export function fieldOfParam(query: string, name: string): { tag: string; field: string } | null {
  const refs = fieldRefs(query).filter((r) => r.tag !== 'SEQ' && r.tag !== 'MATCHED')
  const found = new Map<string, { tag: string; field: string }>()
  for (const st of statements(query, scanSol(query))) {
    if (st.keyword === 'param') continue
    const { toks } = st
    const assigned = assignments(st)
    const opens = (i: number) => i === 0 || OPENS_OPERAND.has(toks[i].text) || assigned.has(i)
      || (toks[i].text === 'if' && toks[i + 1]?.text !== '(')
    const closes = (i: number) => i >= toks.length || CLOSES_OPERAND.has(toks[i].text)
    const compares = (i: number) => COMPARISONS.has(toks[i]?.text) && !assigned.has(i)
    /** The field that is the whole operand ending before, or starting at, token `i`. */
    const before = (i: number) => refs.find((r) => r.end === toks[i - 1]?.end && opens(toks.findIndex((t) => t.start === r.start) - 1))
    const from = (i: number) => refs.find((r) => r.start === toks[i]?.start && closes(toks.findIndex((t) => t.end === r.end) + 1))
    toks.forEach((t, i) => {
      if (t.text !== `$${name}`) return
      let ref: FieldRef | undefined
      let wantsList = false
      if (compares(i - 1) && closes(i + 1)) ref = before(i - 1)
      else if (opens(i - 1) && compares(i + 1)) ref = from(i + 2)
      else if (opens(i - 1) && toks[i + 1]?.text === 'in') {
        ref = from(i + 2)
        wantsList = true
      } else if (['(', ','].includes(toks[i - 1]?.text) && closes(i + 1)) {
        let open = i - 1
        for (let depth = 0; open > 0 && (depth > 0 || toks[open].text !== '('); open--) {
          if (toks[open].text === ')') depth++
          else if (toks[open].text === '(') depth--
        }
        if (toks[open - 1]?.text === 'in') ref = before(open - 1)
      }
      if (ref && wantsList !== (ref.index !== null && ONE_EVENT.test(ref.index))) {
        found.set(`${ref.tag}.${ref.field}`, { tag: ref.tag, field: ref.field })
      }
    })
  }
  return found.size === 1 ? [...found.values()][0] : null
}

export interface ParamHint {
  /** As typed into the parameter's input, not as SOL; most common first. */
  values: { text: string; count: number }[]
  /** The sampled messages that have the field. */
  of: number
  /** `0.5 to 940` */
  range: string | null
}

/** A hinted value as the text a parameter of `type` takes; null when it isn't of that type. */
function paramText(type: SolParam['type'], kind: SolFieldHint['kind'], value: string | number | boolean): string | null {
  const sol = hintValue(kind, value)
  if (sol === null) return null
  if (type === 'string') return typeof value === 'string' && value !== '' && kind !== 'number' ? value : null
  if ((type !== 'number' && type !== 'integer') || typeof value !== 'number') return null
  return 'value' in parseParam({ name: '', type, default: '' }, sol) ? sol : null
}

/** What the sampled messages say about the field a parameter is compared with; null when nothing. */
export function paramHint(hints: SolHints, query: string, p: Pick<SolParam, 'name' | 'type'>): ParamHint | null {
  const compared = p.type === 'duration' || p.type === 'boolean' ? null : fieldOfParam(query, p.name)
  if (!compared) return null
  const numeric = p.type !== 'string'
  const counts = new Map<string, number>()
  let of = 0
  let min: string | number | undefined
  let max: string | number | undefined
  // dates as text, as SOL compares them
  const less = (a: string | number, b: string | number) => (numeric ? Number(a) < Number(b) : a < b)
  for (const e of eventsFor(hints, query, compared.tag)) {
    const f = e.fields.find((x) => x.name === compared.field)
    if (!f || f.present === 0) continue
    of += Math.round(f.present * e.sampled)
    for (const v of f.values) {
      const text = paramText(p.type, f.kind, v.value)
      if (text !== null) counts.set(text, (counts.get(text) ?? 0) + v.count)
    }
    // an index field's date is a time, which SOL doesn't compare with a text
    if (f.min === undefined || f.max === undefined || (numeric ? f.kind !== 'number' : f.kind !== 'date' || f.indexed)) continue
    if (min === undefined || less(f.min, min)) min = f.min
    if (max === undefined || less(max, f.max)) max = f.max
  }
  const values = [...counts].map(([text, count]) => ({ text, count })).sort((a, b) => b.count - a.count).slice(0, MAX_VALUES)
  const shown = (v: string | number) => (typeof v === 'number' ? hintValue('number', v) ?? String(v) : v)
  const range = min === undefined || max === undefined ? null : min === max ? shown(min) : `${shown(min)} to ${shown(max)}`
  return values.length > 0 || range !== null ? { values, of, range } : null
}

// --- notes --------------------------------------------------------------------------------

/** Names the query gives values itself: `set`, `combine` and `replace … dims` targets. */
function writtenNames(query: string): Set<string> {
  const names = new Set<string>()
  for (const st of statements(query, scanSol(query))) {
    if (st.keyword === 'set') {
      const at = st.toks.findIndex((t) => t.text === '=')
      if (at > 1) names.add(st.toks[at - 1].text)
    } else if (st.keyword === 'combine' || st.keyword === 'replace') {
      st.toks.forEach((t, i) => {
        if (st.toks[i + 1]?.text === '=' && ['combine', 'dims', ',', '.'].includes(st.toks[i - 1]?.text)) names.add(t.text)
      })
    }
  }
  return names
}

/** `checkout`, or `checkout and 100 recent view`, … after `the 200 recent`. */
const sampledText = (events: EventHints[]): string => events.length > 3
  ? `${events.reduce((n, e) => n + e.sampled, 0)} recent messages of ${events.length} events`
  : `${events.map((e) => `${e.sampled} recent ${e.name}`).join(' and ')} ${events.length === 1 && events[0].sampled === 1 ? 'message' : 'messages'}`

/** The events of `ref`'s tag when none of their sampled messages has the field; null when it can't be said. */
function unseenIn(hints: SolHints, query: string, ref: FieldRef, written: Set<string>): EventHints[] | null {
  // of a list only the first element is read, so what comes below one isn't judged
  const path = ref.field.split('[')[0]
  const steps = path.split('.')
  if (written.has(steps[0]) || RESERVED_DIMS.has(steps[0]) || /^(?:ix|split)_/.test(steps[0])) return null
  if (steps.length > MAX_DEPTH || steps.some((s) => !/^\w{1,64}$/.test(s))) return null
  const names = eventsOfTag(query, ref.tag)
  if (!names) return null
  const events: EventHints[] = []
  for (const name of names) {
    const e = hints.events.find((x) => x.name === name)
    if (!e || e.sampled === 0 || e.fields.length >= MAX_FIELDS) return null
    if (e.fields.some((f) => f.name === path || f.name.startsWith(`${path}.`) || f.name.startsWith(`${path}[`))) return null
    events.push(e)
  }
  return events
}

const LITERAL_WORDS = new Set(['true', 'false'])
/** Where an operand ends: anything else goes on with it (`2 + …`). */
const CLOSES_OPERAND = new Set([')', ',', 'and', 'or'])
const UNITS = new Set(['ms', 's', 'min', 'h', 'd', 'w'])

/** Whether `ref`, a tag's field without an index, is compared for equality with one literal or parameter. */
function equalsOneValue(query: string, ref: FieldRef): boolean {
  if (!expressionBefore(query, ref.start)?.condition || !wantsOneEvent(query, ref.start)) return false
  const st = statements(query, scanSol(query)).find((s) => s.toks[0].start <= ref.start && ref.start < s.toks[s.toks.length - 1].end)!
  const { toks } = st
  const first = toks.findIndex((t) => t.start === ref.start)
  const last = toks.findIndex((t) => t.end === ref.end)
  const opens = (i: number) => i === 0 || OPENS_OPERAND.has(toks[i].text) || (toks[i].text === 'if' && toks[i + 1]?.text !== '(')
  const closes = (i: number) => i >= toks.length || CLOSES_OPERAND.has(toks[i].text)
  const isOp = (i: number) => toks[i]?.text === '=' || toks[i]?.text === '!='
  const isValue = (t: Tok | undefined) => t !== undefined
    && (t.kind === 'number' || (t.kind === 'string' && !t.unclosed) || t.text.startsWith('$') || LITERAL_WORDS.has(t.text.toLowerCase()))
  if (isOp(last + 1) && opens(first - 1)) {
    let v = last + 2
    if (toks[v]?.text === '-') v++
    return isValue(toks[v]) && closes(toks[v].kind === 'number' && UNITS.has(toks[v + 1]?.text) ? v + 2 : v + 1)
  }
  if (isOp(first - 1) && closes(last + 1)) {
    let v = first - 2
    if (UNITS.has(toks[v]?.text) && toks[v - 1]?.kind === 'number') v--
    if (!isValue(toks[v])) return false
    return opens(v - 1) || (toks[v - 1]?.text === '-' && opens(v - 2))
  }
  return false
}

/** Notes on a query, severity `info`: fields no sampled message of the tag's events has, and lists compared with one value. */
export function hintNotes(query: string, hints: SolHints): Diagnostic[] {
  const notes: Diagnostic[] = []
  const written = writtenNames(query)
  const tags = new Set([...patternTags(query), 'PREFIX', 'SUFFIX',
    ...patternsOf(query).flat().filter((pe) => pe.toks[0].kind === 'ident').map((pe) => pe.toks[0].text)])
  for (const ref of fieldRefs(query)) {
    const { tag, field, start: from, end: to } = ref
    const unseen = unseenIn(hints, query, ref, written)
    if (unseen) {
      notes.push({ from, to, severity: 'info', message: `'${field}' not seen in the ${sampledText(unseen)}` })
    }
    if (ref.index === null && tags.has(tag) && equalsOneValue(query, ref)) {
      notes.push({
        from, to, severity: 'info',
        message: `${tag}.${field} is a list and never equals one value; use ${tag}[0].${field}`,
        actions: [{
          name: `Use ${tag}[0].${field}`,
          apply: (view, at) => view.dispatch({ changes: { from: at + tag.length, insert: '[0]' }, userEvent: 'input' }),
        }],
      })
    }
  }
  return notes
}
