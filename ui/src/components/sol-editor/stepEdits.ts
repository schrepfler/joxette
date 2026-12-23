// Edits on whole steps, paths and runs of events: what the timeline, the Paths menu and a selected run write.
import {
  appendLine, findElement, isRefusal, leadingFilters, nameElement, patternEvent, patternRange, patternsOf, reshapedReason, scanSol,
  statements, timingLine, type ElementRef, type PathStep, type PatternEl, type Refusal, type SolEdit, type TextChange, type TimingRule,
} from './solEdits'
import { isShared, lostStep, sharedReason, unnameable } from './solRecipes'

export type StepTarget = ElementRef | 'PREFIX' | 'SUFFIX'

// --- entities chosen before the main match --------------------------------------------------

/** Puts `match <pattern>` and `filter [not] MATCHED` before the main match, which then runs as it did on what is left. */
function chooseBefore(query: string, pattern: string, keep: boolean): SolEdit | Refusal {
  const sts = statements(query, scanSol(query))
  const mains = sts.filter((st) => st.keyword === 'match').slice(leadingFilters(query))
  const first = sts.find((st) => st.keyword !== 'param')
  // without a match of its own the query starts with the filter
  const at = mains[0]?.toks[0].start ?? first?.toks[0].start
  const lines = `match ${pattern}\nfilter ${keep ? '' : 'not '}MATCHED`
  if (at === undefined) return { changes: [query.trim() === '' ? { from: 0, to: query.length, insert: lines } : appendLine(query, lines)] }
  const before = sts.slice(0, sts.findIndex((st) => st.toks[0].start === at))
  if (before.some((st) => st.keyword === 'replace' || st.keyword === 'collapse' || st.keyword === 'combine')) {
    return { refused: 'Not available while the query changes the events before the match' }
  }
  return { changes: [{ from: at, to: at, insert: `${lines}\n` }] }
}

/** Keeps (or drops) the entities with these events right after each other. */
export function entitiesWithRun(query: string, events: string[], keep: boolean): SolEdit | Refusal {
  return chooseBefore(query, events.map(patternEvent).join(' >> '), keep)
}

/** An element without its tag, split into what it matches and how often. */
function parts(pe: PatternEl, query: string): { body: string; times: string } {
  if (pe.text === '*') return { body: '()', times: '*' }
  const tagged = pe.toks[0].kind === 'ident' && pe.toks[1]?.text === '('
  const toks = tagged ? pe.toks.slice(1) : pe.toks
  const last = toks.at(-1)!
  const from = last.text === '}' ? toks.map((t) => t.text).lastIndexOf('{')
    : toks.length > 1 && ['+', '*', '?'].includes(last.text) ? toks.length - 1 : toks.length
  return {
    body: query.slice(toks[0].start, toks[from - 1].end),
    times: from < toks.length ? query.slice(toks[from].start, last.end) : '',
  }
}

const mayBeEmpty = (times: string) => times === '*' || times === '?' || /^\{\s*(0\s*)?[,}]/.test(times)

/** `times` for an element that took events. */
function atLeastOnce(times: string): string {
  if (times === '*') return '+'
  if (times === '?') return ''
  return mayBeEmpty(times) ? times.replace(/^\{\s*0?/, '{1') : times
}

/**
 * Drops the entities whose path goes through the last of `path`'s nodes: as a pattern from the start, where a step before
 * that node that took no events is left out and one that took some takes at least one.
 */
export function dropPath(query: string, path: PathStep[], pattern: { elements: number[] }): SolEdit | Refusal {
  const refused = reshapedReason(query)
  if (refused !== null) return { refused }
  const main = statements(query, scanSol(query)).filter((st) => st.keyword === 'match').slice(leadingFilters(query))
  if (main.length !== 1) return { refused: 'Only for queries with one match' }
  if (main[0].toks[1]?.text === 'split') return { refused: 'Not available for match split' }
  if (patternRange(main[0])[1] < main[0].toks.length) return { refused: 'Not available for a match with a condition' }

  const all = patternsOf(query).at(-1)!
  const steps = all.filter((pe) => pe.text !== 'start' && pe.text !== 'end')
  const firstElement = path.findIndex((s) => s.kind !== 'event')
  const prefix = (firstElement < 0 ? path : path.slice(0, firstElement)).map((s) => s.name)
  const suffix = firstElement < 0 ? [] : path.slice(firstElement).filter((s) => s.kind === 'event').map((s) => s.name)
  const order = path.filter((s) => s.kind !== 'event').map((s) => pattern.elements.indexOf(s.element!))
  if (order.some((o, i) => o < 0 || o >= steps.length || (i > 0 && o <= order[i - 1]))) {
    return { refused: "This path's order differs from the pattern" }
  }
  /** Steps up to here are known to have taken events or not; those after it may be either. */
  const known = suffix.length > 0 ? steps.length : order.length > 0 ? order.at(-1)! + 1 : 0
  const out = ['start', ...prefix.map(patternEvent)]
  if (firstElement < 0) out.push('*')
  for (const [i, pe] of steps.entries()) {
    const { body, times } = parts(pe, query)
    if (i >= known) out.push(pe.text === '*' ? '*' : body + times)
    else if (order.includes(i)) out.push(body + atLeastOnce(times))
    else if (!mayBeEmpty(times)) return { refused: "This path's order differs from the pattern" }
  }
  out.push(...suffix.map(patternEvent))
  if (all.at(-1)!.text === 'end') out.push('end')
  return chooseBefore(query, out.join(' >> '), false)
}

// --- the next event -------------------------------------------------------------------------

/** Adds `next` to the pattern right after the step; in an unnamed gap right after its event `event`. */
export function addNext(query: string, el: ElementRef, event: string, next: string): SolEdit | Refusal {
  const found = findElement(query, el)
  if (isRefusal(found)) return found
  const { pe, parsed } = found
  if (!parsed.gap) return { changes: [{ from: pe.end, to: pe.end, insert: ` >> ${patternEvent(next)}` }] }
  if (pe.text !== '*') return { refused: 'Only an unnamed gap can take an event' }
  return { changes: [{ from: pe.start, to: pe.end, insert: `* >> ${patternEvent(event)} >> ${patternEvent(next)} >> *` }] }
}

// --- timeline: whole steps ------------------------------------------------------------------

/** Names the steps in one edit; the names are in `targets`' order. */
function nameAll(query: string, targets: StepTarget[]): { names: string[]; changes: TextChange[] } | Refusal {
  const named = new Map<number, string>()
  const changes: TextChange[] = []
  for (const t of targets) {
    const lost = lostStep(query, t) ?? unnameable(query, t)
    if (lost !== null) return { refused: lost }
  }
  const steps = new Map(targets.flatMap((t) => (typeof t === 'string' ? [] : [[t.sourceStart, t] as const])))
  // from last to first, so that none takes another's name
  for (const el of [...steps.values()].sort((a, b) => b.sourceStart - a.sourceStart)) {
    const one = nameElement(query, el, named.values())
    if (isRefusal(one)) return one
    named.set(el.sourceStart, one.tag!)
    changes.push(...one.changes)
  }
  for (const el of steps.values()) {
    const name = named.get(el.sourceStart)!
    if (isShared(query, el, name, named)) return { refused: sharedReason(name) }
  }
  return {
    names: targets.map((t) => (typeof t === 'string' ? t : named.get(t.sourceStart)!)),
    changes: changes.sort((a, b) => a.from - b.from),
  }
}

function withLines(query: string, targets: StepTarget[], lines: (names: string[]) => string[]): SolEdit | Refusal {
  const named = nameAll(query, targets)
  if (isRefusal(named)) return named
  return { changes: [...named.changes, appendLine(query, lines(named.names).join('\n'))] }
}

export const timeSteps = (query: string, steps: StepTarget[], rule: TimingRule) =>
  withLines(query, steps, (names) => names.map((n) => timingLine(n, rule)))

export const removeSteps = (query: string, steps: StepTarget[]) =>
  withLines(query, steps, (names) => names.map((n) => `replace ${n} with null`))

/** Sends the steps' messages again right after them. `alwaysThere`: the last step can't be without events. */
export function repeatSteps(query: string, steps: StepTarget[], alwaysThere: boolean): SolEdit | Refusal {
  // the copies go where the last step is: without events it has no place
  if (steps.length > 1 && !alwaysThere) return { refused: NO_PLACE_REASON }
  return withLines(query, steps, (names) => [`replace ${names.at(-1)} with ${[names.at(-1), ...names].join(' >> ')}`])
}

export const NO_PLACE_REASON = 'This step can be without events, and nothing can be placed next to it then'

/**
 * Copies the steps next to `at`, or moves them there. `at` must be a step that always has events: nothing is put next to
 * one without, and a move would lose the messages.
 */
export function pasteSteps(query: string, steps: StepTarget[], at: StepTarget, side: 'before' | 'after', move: boolean): SolEdit | Refusal {
  const same = (t: StepTarget) => (typeof t === 'string' || typeof at === 'string' ? t === at : t.sourceStart === at.sourceStart)
  if (move && steps.some(same)) return { refused: "A step can't be moved next to itself" }
  return withLines(query, [...steps, at], (names) => {
    const target = names.at(-1)!
    const copied = names.slice(0, -1)
    return [
      `replace ${target} with ${(side === 'after' ? [target, ...copied] : [...copied, target]).join(' >> ')}`,
      ...(move ? copied.map((n) => `replace ${n} with null`) : []),
    ]
  })
}

export interface EditLine { from: number; to: number; text: string }

/** The lines after the main match that change times or events, in order. */
export function editLines(query: string): EditLine[] {
  const sts = statements(query, scanSol(query))
  const match = sts.map((st) => st.keyword).lastIndexOf('match')
  return sts.slice(match + 1)
    .filter((st) => ['set', 'replace', 'collapse'].includes(st.keyword))
    .map((st) => {
      const [from, to] = [st.toks[0].start, st.toks.at(-1)!.end]
      return { from, to, text: query.slice(from, to) }
    })
}

/** Takes the line out of the query, with its line break. */
export function removeLine(query: string, { from, to }: EditLine): SolEdit {
  const lead = /\n[ \t]*$/.exec(query.slice(0, from))?.[0].length ?? 0
  return { changes: [{ from: from - lead, to, insert: '' }] }
}

/** The steps whose messages the query sends more than once: copied, and not taken away where they were. */
export function sentAgain(query: string): string[] {
  const twice = new Set<string>()
  const copied = new Set<string>()
  for (const st of statements(query, scanSol(query))) {
    if (st.keyword !== 'replace') continue
    const texts = st.toks.map((t) => t.text)
    const target = texts[1]
    const end = texts.indexOf('dims')
    const into = texts.slice(texts.indexOf('with') + 1, end < 0 ? undefined : end)
    if (into[0] === 'null') {
      copied.delete(target)
      continue
    }
    const sources = into.flatMap((t, i) =>
      t.startsWith('@') ? [t.slice(1)] : /^\w+$/.test(t) && into[i + 1] !== '(' && (i === 0 || into[i - 1] === '>>') ? [t] : [])
    for (const [i, s] of sources.entries()) {
      if (sources.indexOf(s) !== i) twice.add(s)
      else if (s !== target) copied.add(s)
    }
  }
  return [...new Set([...twice, ...copied])]
}
