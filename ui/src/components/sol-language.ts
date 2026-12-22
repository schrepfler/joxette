/**
 * CodeMirror 6 language support for SOL (Sequence Operations Language).
 *
 * Provides:
 *   - Syntax highlighting via a hand-rolled stream tokeniser
 *   - Context-aware autocompletion:
 *       · After `match` / `>>` / `|`  → event type names (message types)
 *       · After `Tag.` or `SEQ.`      → field names, nested ones included (`plan`, `address.city`)
 *       · After `if`/`filter`/`set`/`=`/operators → functions, tags, index fields
 *       · General                     → keywords + snippets + all of the above
 *   - Function signature tooltips when cursor is inside a function call
 *   - Live syntax linting (balanced brackets, unknown names)
 *   - With field hints ({@link setSolHints}): each event's own fields and values, and notes (see `sol-hints.ts`)
 */

import { StreamLanguage, LanguageSupport, type StringStream } from '@codemirror/language'
import {
  autocompletion,
  type CompletionContext,
  type CompletionResult,
  type Completion,
} from '@codemirror/autocomplete'
import { linter, type Diagnostic } from '@codemirror/lint'
import { hoverTooltip, type Tooltip } from '@codemirror/view'
import { StateEffect, StateField, type EditorState } from '@codemirror/state'
import type { SolHints, SolIndexField } from '../api/client'
import { hintNotes, hintedFields, hintedValues, usableHints } from './sol-hints'
import { collapseCanStart, collapseEventTokens, collapseNameStart, eventTextStart, inPattern, maskSol, patternEvent, patternEventTokens, scanSol, solString, unquoted, type Tok } from './sol-editor/solEdits'

// ── Token definitions ──────────────────────────────────────────────────────────

const KEYWORDS    = ['match', 'split', 'filter', 'set', 'replace', 'combine', 'with', 'param', 'if', 'and', 'or', 'not', 'null', 'start', 'end']
const IMPLICIT_TAGS = ['MATCHED', 'PREFIX', 'SUFFIX', 'SEQ']

// Functions with signature metadata for hover / completion detail
interface FnSig { params: string[]; returns: string; desc: string }
const FUNCTION_SIGS: Record<string, FnSig> = {
  duration:       { params: ['from', 'to'],                 returns: 'duration', desc: 'Time between two events or timestamps' },
  length:         { params: ['collection'],                  returns: 'number',   desc: 'Number of elements in a collection' },
  sum:            { params: ['...values'],                   returns: 'number',   desc: 'Sum of numeric values' },
  min:            { params: ['...values'],                   returns: 'number',   desc: 'Minimum value' },
  max:            { params: ['...values'],                   returns: 'number',   desc: 'Maximum value' },
  avg:            { params: ['...values'],                   returns: 'number',   desc: 'Average of numeric values' },
  any:            { params: ['...booleans'],                 returns: 'boolean',  desc: 'True if any argument is true' },
  all:            { params: ['...booleans'],                 returns: 'boolean',  desc: 'True if all arguments are true' },
  unique:         { params: ['collection'],                  returns: 'array',    desc: 'Deduplicated values' },
  position:       { params: ['event'],                       returns: 'number',   desc: 'Index of event in sequence' },
  concat:         { params: ['...strings'],                  returns: 'string',   desc: 'Concatenate strings' },
  lower:          { params: ['string'],                      returns: 'string',   desc: 'Lowercase a string' },
  upper:          { params: ['string'],                      returns: 'string',   desc: 'Uppercase a string' },
  strlen:         { params: ['string'],                      returns: 'number',   desc: 'Length of a string' },
  coalesce:       { params: ['...values'],                   returns: 'any',      desc: 'First non-null value' },
  now:            { params: [],                              returns: 'timestamp', desc: 'Current timestamp' },
  abs:            { params: ['number'],                      returns: 'number',   desc: 'Absolute value' },
  is_nan:         { params: ['value'],                       returns: 'boolean',  desc: 'True for NaN, or a string spelling it in any case (nan, -NaN); element-wise on arrays' },
  is_inf:         { params: ['value'],                       returns: 'boolean',  desc: 'True for ±Infinity, or a string spelling it in any case (inf, -Infinity); element-wise on arrays' },
  round:          { params: ['number', 'decimals?'],         returns: 'number',   desc: 'Round to N decimal places' },
  floor:          { params: ['number'],                      returns: 'number',   desc: 'Round down' },
  ceiling:        { params: ['number'],                      returns: 'number',   desc: 'Round up' },
  log:            { params: ['number', 'base?'],             returns: 'number',   desc: 'Logarithm' },
  date:           { params: ['timestamp'],                   returns: 'date',     desc: 'Extract date part' },
  time:           { params: ['timestamp'],                   returns: 'time',     desc: 'Extract time part' },
  datetime:       { params: ['string'],                      returns: 'timestamp', desc: 'Parse a datetime string' },
  datepart:       { params: ['unit', 'timestamp'],           returns: 'number',   desc: 'Extract a date/time part (year, month, day, …)' },
  time_bucket:    { params: ['bucket', 'timestamp'],         returns: 'timestamp', desc: 'Truncate timestamp to bucket boundary' },
  edit_distance:  { params: ['a', 'b'],                      returns: 'number',   desc: 'Levenshtein edit distance between two strings' },
  regex_count:    { params: ['string', 'pattern'],           returns: 'number',   desc: 'Count regex matches in string' },
  regex_substr:   { params: ['string', 'pattern', 'group?'],returns: 'string',   desc: 'Extract first regex match' },
  regex_replace:  { params: ['string', 'pattern', 'repl'],  returns: 'string',   desc: 'Replace regex matches' },
  geo_distance:   { params: ['lat1', 'lon1', 'lat2', 'lon2'], returns: 'number', desc: 'Haversine distance in km' },
  geo_contains:   { params: ['point', 'polygon'],            returns: 'boolean',  desc: 'Point-in-polygon test' },
  least:          { params: ['a', 'b'],                      returns: 'any',      desc: 'Smaller of two values, element-wise' },
  greatest:       { params: ['a', 'b'],                      returns: 'any',      desc: 'Larger of two values, element-wise' },
  after:          { params: ['Tag'],                         returns: 'events',   desc: "Events after the tag's last event" },
  before:         { params: ['Tag'],                         returns: 'events',   desc: "Events before the tag's first event" },
  flatten:        { params: ['array'],                       returns: 'array',    desc: 'Flatten nested arrays one level' },
}
const FUNCTIONS = Object.keys(FUNCTION_SIGS)

function fnDetail(name: string): string {
  const sig = FUNCTION_SIGS[name]
  if (!sig) return 'function'
  return `${name}(${sig.params.join(', ')}): ${sig.returns} — ${sig.desc}`
}

// ── Stream language (tokeniser) ────────────────────────────────────────────────

/** `goesOn`: the last token leaves a pattern or a list open, so the next line starts no statement. */
interface StreamState { inString: boolean; goesOn: boolean }

/** `collapse` is a keyword only where it starts a statement; elsewhere it is a name. */
function isCollapseStatement(stream: StringStream, state: StreamState): boolean {
  return stream.current() === 'collapse' && !state.goesOn && stream.string.slice(0, stream.start).trim() === ''
    && /^[ \t]+(?:'|[^ \t()[\]{},.^*+?/=<>\-|:])/.test(stream.string.slice(stream.pos))
}

function readToken(stream: StringStream, state: StreamState): string | null {
  if (state.inString) {
    if (stream.skipTo("'")) { stream.next(); state.inString = false }
    else stream.skipToEnd()
    return 'string'
  }
  if (stream.peek() === "'") {
    stream.next(); state.inString = true
    if (stream.skipTo("'")) { stream.next(); state.inString = false }
    else stream.skipToEnd()
    return 'string'
  }
  if (stream.match('//')) { stream.skipToEnd(); return 'comment' }
  if (stream.match(/^-?\d+(\.\d+)?(ms|min|h|d|w|s)?/)) return 'number'
  if (stream.match('>>')) return 'operator'
  if (stream.match(/^[*+?^|]/)) return 'operator'
  if (stream.match(/^[<>!=]=?/)) return 'operator'
  if (stream.match(/^[-+*/^]/)) return 'operator'
  if (stream.match(/^[A-Za-z_][A-Za-z0-9_]*/)) {
    const word = stream.current()
    if (KEYWORDS.includes(word.toLowerCase()) || isCollapseStatement(stream, state)) return 'keyword'
    if (FUNCTIONS.includes(word.toLowerCase()))   return 'builtin'
    if (IMPLICIT_TAGS.includes(word))             return 'typeName'
    if (/^[A-Z]/.test(word))                      return 'typeName'
    return 'variableName'
  }
  if (stream.match(/^[()[\]{},.:@$]/)) return 'punctuation'
  stream.next()
  return null
}

const solStreamLanguage = StreamLanguage.define<StreamState>({
  name: 'sol',
  startState: () => ({ inString: false, goesOn: false }),

  // A doubled quote closes and reopens the string, which reads as one string token.
  token(stream, state) {
    const style = readToken(stream, state)
    const text = stream.current().trim()
    if (text && style !== 'comment') state.goesOn = /^(?:>>|[|,(]|match|split)$/.test(text)
    return style
  },

  languageData: {
    commentTokens: { line: '//' },
    closeBrackets: { brackets: ['(', '[', '{', "'"] },
  },
})

// ── Field hints ────────────────────────────────────────────────────────────────

/** Replaces the hints. They live in the state, so an arrival touches neither the text, the cursor, the history nor an open list. */
export const setSolHints = StateEffect.define<SolHints | undefined>()
export const solHintsField = StateField.define<SolHints | undefined>({
  create: () => undefined,
  update: (hints, tr) => tr.effects.reduce((h, e) => (e.is(setSolHints) ? e.value : h), hints),
})
const hintsOf = (state: EditorState) => usableHints(state.field(solHintsField, false))

// ── Context detection ──────────────────────────────────────────────────────────

type CursorCtx =
  | 'match-pattern'   // after match / >> / | — wants event type names
  | 'event-type'      // inside a tag's binding parens, e.g. `B(`, or after `collapse` — wants only event types
  | 'tag-field'       // after Tag. or SEQ. etc. — wants bare field names
  | 'expression'      // after if/filter/set/=/operator — wants functions, tags, index fields
  | 'param-ref'       // after `$` — wants declared `param` names
  | 'general'         // anywhere else

/** The tag whose field ends `text` (`A[0].address.ci`), and where the field starts (its `a`), or null. */
function openTagField(text: string): { tag: string; tagStart: number; tagEnd: number; index: string | null; start: number } | null {
  const m = /(?<![\w.])(([A-Z][A-Za-z0-9_]*)\s*(?:\[([^\]]*)\])?\s*\.)(?:\w|\.|\[-?\d*\])*$/.exec(text)
  if (!m || inPattern(text, m.index)) return null
  return { tag: m[2], tagStart: m.index, tagEnd: m.index + m[2].length, index: m[3] ?? null, start: m.index + m[1].length }
}

export function detectContext(beforeCursor: string): CursorCtx {
  if (collapseNameStart(beforeCursor, beforeCursor.length) !== null) return 'event-type'

  // Quoted text and comments blanked; strip trailing whitespace
  const text = maskSol(beforeCursor).trimEnd()

  // `$name` reference to a declared param
  if (/\$\w*$/.test(text)) return 'param-ref'

  // Dot after an implicit tag or capitalised tag name → field access
  if (openTagField(text)) return 'tag-field'

  // Inside a tag's binding parens — e.g. `B(` or `B(foot` — wants only event types
  if (/(?:>>|\||match(?:\s+split)?)\s+[A-Za-z_][A-Za-z0-9_]*\(\s*[\w.]*$/.test(text)) {
    return 'event-type'
  }

  // After >> or | — inside a MATCH pattern
  if (/(?:>>|\|)\s*[\w.]*$/.test(text)) return 'match-pattern'

  // Opening of a match clause (start of line or after newline, possibly after "match split")
  if (/(?:^|[\n;])\s*match(?:\s+split)?\s+[\w.]*$/.test(text)) return 'match-pattern'

  // Inside if / filter / set / after = or comparison operator
  if (/(?:if|filter|set|and|or|not|=|<|>|!|,)\s*[\w$.]*$/.test(text)) return 'expression'

  return 'general'
}

// ── Completion provider ────────────────────────────────────────────────────────

const KEYWORD_COMPLETIONS: Completion[] = KEYWORDS.map(k => ({ label: k, type: 'keyword' }))

const FUNCTION_COMPLETIONS: Completion[] = FUNCTIONS.map(f => ({
  label: f + '()', type: 'function', apply: f + '(',
  detail: fnDetail(f),
  boost: 0,
}))

/** Offered only where it starts a statement, unlike the other keywords. */
const COLLAPSE_COMPLETION: Completion = { label: 'collapse', type: 'keyword', detail: 'keep the first of each run of an event' }

const TAG_COMPLETIONS: Completion[] = IMPLICIT_TAGS.map(t => ({
  label: t, type: 'constant', detail: 'implicit tag', boost: 2,
}))

// Symbolic operators from the SOL spec (docs/sol-specification.md, "Functions &
// Operators Reference" + the MATCH pattern/quantifier tables). These have no
// word boundary for CodeMirror's default word-matcher to key off of, so unlike
// keywords/functions they were previously invisible in the completion popup —
// listed explicitly here, one entry per unique symbol, so every meaning of an
// overloaded symbol (e.g. `*` is both a quantifier and multiplication) shows
// up in a single place rather than two easily-confused near-duplicate entries.
export const OPERATOR_COMPLETIONS: Completion[] = [
  // Match-pattern connectives and quantifiers
  { label: '>>', type: 'keyword', detail: 'followed by',
    info: 'p1 >> p2 — p1 immediately followed by p2. Chain with a wildcard for "followed eventually by": p1 >> * >> p2.' },
  { label: '*', type: 'keyword', detail: 'zero or more / wildcard / multiplication',
    info: 'Quantifier: zero or more, e.g. Tag(event)*. Between two >> it is a wildcard matching any events in between. In an expression it is multiplication.' },
  { label: '+', type: 'keyword', detail: 'one or more / addition',
    info: 'Quantifier: one or more, e.g. Tag(event)+. In an expression it is addition.' },
  { label: '?', type: 'keyword', detail: 'zero or one',
    info: 'Optional: zero or one occurrence, e.g. Tag(event)?.' },
  { label: '|', type: 'keyword', detail: 'or (alternation)',
    info: 'Match any of the listed events, e.g. Tag(event1 | event2).' },
  { label: '^', type: 'keyword', detail: 'exclusion / exponentiation',
    info: 'Inside a binding, e.g. Tag(^event1, event2): match any event NOT in the list. In an expression it is exponentiation.' },
  { label: '{n}', type: 'keyword', detail: 'exactly n',
    info: 'Exactly n occurrences, e.g. Tag(event){3}.' },
  { label: '{n,}', type: 'keyword', detail: 'at least n',
    info: 'At least n occurrences, e.g. Tag(event){2,}.' },
  { label: '{,m}', type: 'keyword', detail: 'at most m',
    info: 'At most m occurrences, e.g. Tag(event){,5}.' },
  { label: '{n,m}', type: 'keyword', detail: 'between n and m',
    info: 'Between n and m occurrences (inclusive), e.g. Tag(event){1,3}.' },
  // Relational
  { label: '=', type: 'keyword', detail: 'equals', info: 'Equality comparison.' },
  { label: '!=', type: 'keyword', detail: 'not equal', info: 'Inequality comparison.' },
  { label: '<', type: 'keyword', detail: 'less than', info: 'Less-than comparison.' },
  { label: '>', type: 'keyword', detail: 'greater than', info: 'Greater-than comparison.' },
  { label: '<=', type: 'keyword', detail: 'less than or equal', info: 'Less-than-or-equal comparison.' },
  { label: '>=', type: 'keyword', detail: 'greater than or equal', info: 'Greater-than-or-equal comparison.' },
  { label: 'between', type: 'keyword', detail: 'range test', info: 'v between a and b — inclusive range test.' },
  { label: 'in', type: 'keyword', detail: 'array membership', info: 'v in array — true if v equals one of the array’s elements.' },
  // Arithmetic (symbols not already covered above)
  { label: '-', type: 'keyword', detail: 'subtraction', info: 'Subtraction.' },
  { label: '/', type: 'keyword', detail: 'division', info: 'Division.' },
]

const RECIPE_SNIPPETS: Completion[] = [
  { label: 'match A >> * >> B',      type: 'text', detail: 'funnel pattern',   apply: 'match A(event_a) >> * >> B(event_b)' },
  { label: 'match split E()',        type: 'text', detail: 'sessionize',       apply: 'match split E()\nif SUFFIX[0].dt > 30min' },
  { label: 'filter MATCHED',         type: 'keyword', detail: 'keep matched only' },
  { label: 'filter not MATCHED',     type: 'keyword', detail: 'keep unmatched only' },
  { label: 'set SEQ.label = ',       type: 'text', detail: 'add dimension' },
  { label: 'filter length(SEQ) > ',  type: 'text', detail: 'min length guard' },
  { label: 'duration(A, B)',         type: 'function', detail: 'time between tags', apply: 'duration(A, B)' },
]

/** Names declared by `param <name> = <literal>` lines in a SOL document. */
export function declaredParams(doc: string): string[] {
  const names: string[] = []
  for (const m of maskSol(doc).matchAll(/^\s*param\s+([A-Za-z_]\w*)\s*=/gm)) if (!names.includes(m[1])) names.push(m[1])
  return names
}

const TIMING_COMPLETIONS: Completion[] = [
  { label: 'dt',   type: 'property', detail: 'time since the previous event (read-only)', boost: 4 },
  { label: 'pace', type: 'property', detail: 'replay wait before this event', boost: 4 },
]

/** A field path SOL can write after a tag's dot: plain names only, since `first-name` would be a subtraction. */
const SOL_FIELD = /^[A-Za-z_]\w*(?:\[\d+\])*(?:\.[A-Za-z_]\w*(?:\[\d+\])*)*$/

/** The quoted text or comment `pos` is inside, if any. */
function enclosing(doc: string, pos: number): Tok | undefined {
  return scanSol(doc).find(t => t.start < pos
    && (t.kind === 'comment' ? pos <= t.end : t.kind === 'string' && (pos < t.end || t.unclosed === true)))
}

/** A number (or its start), `true`, `false` or `null`: complete as typed, and no name starts so. */
const COMPLETE_VALUE = /^(?:\d.*|true|false|null)$/i

export function makeCompletionProvider(messageTypes: string[], fieldPaths: string[], indexFields: SolIndexField[] = []) {
  // Build completions from live data
  const typesWith = (hints: SolHints | undefined): Completion[] =>
    [...new Set([...messageTypes, ...hints?.events.map(e => e.name) ?? []])].map(name => ({
      label: name, type: 'variable', detail: 'event type', boost: 3, apply: patternEvent(name),
    }))
  let types = { hints: undefined as SolHints | undefined, completions: typesWith(undefined) }

  // Payload fields after a tag's dot: `orderId`, `address.city`. SOL has no `$.` paths.
  const fieldCompletions: Completion[] = fieldPaths
    .filter(p => p.startsWith('$.value.'))
    .map(p => p.slice('$.value.'.length))
    .filter(p => SOL_FIELD.test(p))
    .map(p => ({ label: p, type: 'property', detail: 'field', boost: 3 }))

  // Index fields are plain dims in SOL: `A.ix_name`, or `ix_name` in an expression
  const indexFieldCompletions: Completion[] = indexFields.map(f => ({
    label: f.name, type: 'property', detail: `indexed ${f.type} · ${f.expression}`, boost: 4,
  }))

  return (ctx: CompletionContext): CompletionResult | null => {
    const doc = ctx.state.doc.toString()
    const hints = hintsOf(ctx.state)
    if (types.hints !== hints) types = { hints, completions: typesWith(hints) }
    const typeCompletions = types.completions
    const within = enclosing(doc, ctx.pos)
    if (within) {
      // Inside quotes only an event name of a pattern or `collapse`, or the value of a field with hints, is completed.
      if (within.kind !== 'string') return null
      const quoted = inPattern(doc, within.start) || collapseNameStart(doc, within.start) !== null ? typeCompletions
        : hints ? hintedValues(hints, doc, within.start + 1, true)?.options ?? [] : []
      if (quoted.length === 0) return null
      // A closed name is replaced up to its closing quote, unless what follows the cursor looks like the query
      // going on: then this name's quote is missing and the one found opens another text.
      const closed = !within.unclosed && !/[\n>|,()^[\]{}=]/.test(doc.slice(ctx.pos, within.end - 1))
      const close = closed ? '' : "'"
      return {
        from: within.start + 1,
        to: closed ? within.end - 1 : ctx.pos,
        options: quoted.map(c => ({ ...c, apply: solString(c.label).slice(1, -1) + close })),
        validFor: /^[^']*$/,
      }
    }
    const word = ctx.matchBefore(/[\w$.]*/)
    if (!word && !ctx.explicit) return null
    // Enter takes the first suggestion of an open list, so there is none behind a complete value.
    if (!inPattern(doc, ctx.pos) && (COMPLETE_VALUE.test(word?.text ?? '')
      || (!word?.text && scanSol(doc).some(t => t.kind === 'string' && !t.unclosed && t.end === ctx.pos)))) return null

    // An unquoted event name may hold characters no word has (`order-cr`, `urn:or`): replace all of it. Names are
    // left out behind text that is in none of them.
    const start = eventTextStart(doc, ctx.pos)
    let offerTypes = true
    if (start !== null && start < (word?.from ?? ctx.pos)) {
      const named = (typed: string) => (c: Completion) => c.label.toLowerCase().includes(typed.toLowerCase())
      const options = typeCompletions.filter(named(doc.slice(start, ctx.pos)))
      if (options.length > 0) return { from: start, options, validFor: typed => typeCompletions.some(named(typed)) }
      offerTypes = /[\s>|,(^]/.test(doc[(word?.from ?? ctx.pos) - 1])
    }

    let tagFields: Completion[] | null = null
    let valueOptions: Completion[] = []
    let from  = word?.from ?? ctx.pos
    let text  = word?.text ?? ''
    const before = doc.slice(0, ctx.pos)
    const ctxKind = detectContext(before)

    if (ctxKind === 'param-ref') {
      const ref = ctx.matchBefore(/\$\w*/)
      // SOL has no `Tag.$name`: a parameter is a value, never a field's name
      if (!ref || /\.\s*$/.test(maskSol(doc.slice(0, ref.from)))) return null
      const typed = ref.text.toLowerCase()
      const options = declaredParams(doc).map((n): Completion =>
        ({ label: '$' + n, type: 'variable', detail: 'param', boost: 5 }),
      ).filter(c => c.label.toLowerCase().startsWith(typed))
      return options.length ? { from: ref.from, options, validFor: /^\$\w*$/ } : null
    }
    if (ctxKind === 'tag-field') {
      // complete the whole path after the tag's dot (`address.ci`), not the `Tag.` run
      const open = openTagField(maskSol(before).trimEnd())!
      if (open.tag === 'MATCHED') return null // SOL reads `MATCHED` alone, never a field of it
      from = /\s$/.test(before) ? ctx.pos : open.start
      text = before.slice(from)
      if (hints) tagFields = hintedFields(hints, doc, { ...open, from }, TIMING_COMPLETIONS, [...indexFieldCompletions, ...fieldCompletions])
    } else if (hints) {
      const values = hintedValues(hints, doc, ctx.pos)
      if (values) {
        const typed = before.slice(values.from).toLowerCase()
        const signed = values.from < from // `-` is in no word: a negative number is replaced from its sign
        valueOptions = values.options.filter(c => signed ? typed === '-' && c.label.startsWith('-') : c.label.toLowerCase().includes(typed))
        if (signed && valueOptions.length > 0) return { from: values.from, options: valueOptions, validFor: /^-$/ }
      }
    }

    let pool: Completion[]
    switch (ctxKind) {
      case 'match-pattern':
        pool = [...typeCompletions, ...TAG_COMPLETIONS, ...OPERATOR_COMPLETIONS]
        break
      case 'event-type':
        pool = typeCompletions
        break
      case 'tag-field':
        pool = tagFields ?? [...TIMING_COMPLETIONS, ...indexFieldCompletions, ...fieldCompletions]
        break
      case 'expression':
        pool = [...indexFieldCompletions, ...FUNCTION_COMPLETIONS, ...TAG_COMPLETIONS, ...OPERATOR_COMPLETIONS]
        break
      case 'general':
      default:
        pool = [
          ...TAG_COMPLETIONS,
          ...typeCompletions,
          ...KEYWORD_COMPLETIONS,
          ...FUNCTION_COMPLETIONS,
          ...OPERATOR_COMPLETIONS,
          ...RECIPE_SNIPPETS,
          ...indexFieldCompletions,
        ]
        break
    }

    if (ctxKind !== 'tag-field' && /(?:^|\n)[ \t]*$/.test(doc.slice(0, from)) && collapseCanStart(doc, from)) {
      pool = [...pool, COLLAPSE_COMPLETION]
    }
    if (!offerTypes) pool = pool.filter(c => !typeCompletions.includes(c))
    const filtered = [...valueOptions, ...text
      ? pool.filter(c => c.label.toLowerCase().includes(text.toLowerCase()))
      : pool]

    if (filtered.length === 0) return null
    return { from, options: filtered, validFor: typed => /^[\w$.]*$/.test(typed) && !COMPLETE_VALUE.test(typed) }
  }
}

// ── Function signature hover tooltip ─────────────────────────────────────────

function makeSigTooltip() {
  return hoverTooltip((view, pos): Tooltip | null => {
    // Find the word under the cursor
    if (enclosing(view.state.doc.toString(), pos)) return null
    const line = view.state.doc.lineAt(pos)
    const lineText = line.text
    const colInLine = pos - line.from

    // Walk backwards to find word start
    let start = colInLine
    while (start > 0 && /\w/.test(lineText[start - 1])) start--
    let end = colInLine
    while (end < lineText.length && /\w/.test(lineText[end])) end++

    const word = lineText.slice(start, end).toLowerCase()
    const sig = FUNCTION_SIGS[word]
    if (!sig) return null

    return {
      pos: line.from + start,
      end: line.from + end,
      above: true,
      create() {
        const dom = document.createElement('div')
        dom.style.cssText = 'padding:4px 8px;font-family:var(--font-mono);font-size:0.75rem;max-width:380px;line-height:1.5'
        dom.innerHTML =
          `<strong>${word}(${sig.params.join(', ')})</strong>` +
          ` <span style="opacity:0.6">→ ${sig.returns}</span>` +
          `<br><span style="opacity:0.75">${sig.desc}</span>`
        return { dom }
      },
    }
  })
}

// ── Linter ─────────────────────────────────────────────────────────────────────

/** Local diagnostics: unbalanced brackets and names the sampled data doesn't have. */
export function solDiagnostics(doc: string, messageTypes: string[], fieldPaths: string[], sampled?: SolHints): Diagnostic[] {
  const hints = usableHints(sampled)
  const typeSet  = new Set([...messageTypes, ...hints?.events.map(e => e.name) ?? []].map(t => t.toLowerCase()))
  // hints that left events out can't tell that a name is unknown; those that only looked at recently recorded messages
  // may miss any event named by its topic, whatever the message types say
  const typesKnown = !sampled?.recordedFrom && (messageTypes.length > 0 || (hints !== undefined && !hints.eventsCut))
  const fieldSet = new Set(fieldPaths)
  const diagnostics: Diagnostic[] = []

  // 1. Balanced parens/brackets
  const stack: Array<{ ch: string; pos: number }> = []
  const pairs: Record<string, string> = { ')': '(', ']': '[', '}': '{' }
  for (const { kind, text: ch, start } of scanSol(doc)) {
    if (kind !== 'punct') continue
    if (ch === '(' || ch === '[' || ch === '{') {
      stack.push({ ch, pos: start })
    } else if (ch === ')' || ch === ']' || ch === '}') {
      if (stack.length === 0 || stack[stack.length - 1].ch !== pairs[ch]) {
        diagnostics.push({ from: start, to: start + 1, severity: 'error', message: `Unmatched '${ch}'` })
      } else {
        stack.pop()
      }
    }
  }
  for (const { ch, pos } of stack) {
    diagnostics.push({ from: pos, to: pos + 1, severity: 'error', message: `Unclosed '${ch}'` })
  }

  // 2. Unknown event type names in MATCH patterns and after `collapse` (only if we have real data)
  if (typesKnown) {
    for (const t of [...patternEventTokens(doc), ...collapseEventTokens(doc)]) {
      const name = unquoted(t)
      if (t.unclosed || typeSet.has(name.toLowerCase())) continue
      // an event without a message type is named by its topic, which only the hints list
      if (!hints && t.kind === 'string') continue
      diagnostics.push({
        from: t.start, to: t.end,
        severity: 'warning',
        message: `Unknown event type '${name}' — not seen in sampled data`,
      })
    }
  }

  // 3. Flag `$.value.xxx` field references not in the field set (only if we have real data)
  if (fieldSet.size > 0) {
    const code = maskSol(doc)
    const fieldRefRe = /\$\.value\.\w[\w.]*/g
    let fr: RegExpExecArray | null
    while ((fr = fieldRefRe.exec(code)) !== null) {
      const ref = fr[0]
      if (!fieldSet.has(ref)) {
        diagnostics.push({
          from: fr.index, to: fr.index + ref.length,
          severity: 'warning',
          message: `Field '${ref}' not found in sampled data`,
        })
      }
    }
  }

  return hints ? [...diagnostics, ...hintNotes(doc, hints)] : diagnostics
}

// ── Public factory ─────────────────────────────────────────────────────────────

export interface SolLanguageOptions {
  /** Distinct message_type values from the cassette — for MATCH autocompletion */
  messageTypes?: string[]
  /** Sampled JSONPaths; the `$.value.` ones are offered as `x` after a tag's dot */
  fieldPaths?: string[]
  /** `ix_` index fields of the entity type */
  indexFields?: SolIndexField[]
  /** What sampled messages look like, as known now; {@link setSolHints} replaces it. */
  hints?: SolHints
}

export function solLanguage(opts: SolLanguageOptions = {}): LanguageSupport {
  const messageTypes = opts.messageTypes ?? []
  const fieldPaths   = opts.fieldPaths   ?? []
  const indexFields  = opts.indexFields  ?? []

  return new LanguageSupport(solStreamLanguage, [
    solHintsField.init(() => opts.hints),
    autocompletion({
      override: [makeCompletionProvider(messageTypes, fieldPaths, indexFields)],
      activateOnTyping: true,
      maxRenderedOptions: 30,
    }),
    makeSigTooltip(),
    // hints without events still say that not every message was looked at
    linter(view => solDiagnostics(view.state.doc.toString(), messageTypes, fieldPaths, view.state.field(solHintsField, false)), {
      delay: 400, needsRefresh: u => u.transactions.some(t => t.effects.some(e => e.is(setSolHints))),
    }),
  ])
}

// Legacy overload — backwards compat for callers passing a plain string[]
// (previously `eventNames`). Treats the array as fieldPaths.
export function solLanguageLegacy(eventNames: string[] = []): LanguageSupport {
  return solLanguage({ fieldPaths: eventNames })
}
