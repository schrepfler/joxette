// An open panel holds a step of the query by its offsets, which an edit moves: it is found again in a newer preview.
import type { SolBatchResult } from '../../api/client'
import { elementRefFor } from './elementMenus'
import { isName, patternsOf, stepName, unquoted, type ElementRef, type PatternEl } from './solEdits'

export interface OpenStep {
  target: ElementRef | 'PREFIX' | 'SUFFIX'
  /** The target's pattern element number; null when the result it was picked in had none. */
  element: number | null
}

/** `open` with its target as `result` places it; null when the element is gone. */
export function followStep<T extends OpenStep>(open: T, result: SolBatchResult, entityType: string): T | null {
  if (typeof open.target === 'string') return open
  const ref = open.element === null
    ? null : elementRefFor({ query: '', resultQuery: null, result, entityType }, open.element)
  return ref ? { ...open, target: ref } : null
}

/** The events an element names, without its tag: naming or renaming a step doesn't change them. */
function events(pe: PatternEl): string[] {
  return pe.toks.filter((t, i) => isName(t) && pe.toks[i + 1]?.text !== '(').map(unquoted)
}

/**
 * A step without a name (a gap, an anchor, a group) goes by its own text and the events of the next named step: gaps
 * all look alike, and what stands before one changes when a step is inserted there.
 */
function identity(pe: PatternEl): unknown {
  const name = stepName(pe)
  if (name !== null) return name
  let next = pe.next
  while (next && stepName(next) === null) next = next.next
  return [pe.text, next ? events(next) : null]
}

/**
 * What tells a step from the others whatever the offsets: its identity, which of the steps sharing it this is, and how
 * many there are. Null when there is no element at `ref`.
 */
export function stepKey(query: string, ref: ElementRef): string | null {
  const all = patternsOf(query).flat()
  const step = all.find((pe) => pe.start === ref.sourceStart && pe.end === ref.sourceEnd)
  if (!step) return null
  const own = JSON.stringify(identity(step))
  const same = all.filter((pe) => JSON.stringify(identity(pe)) === own)
  return JSON.stringify([own, same.indexOf(step), same.length])
}

/** The offsets of the step `key` (see `stepKey`) in `query`; null when it isn't there. */
export function findStep(query: string, key: string): { sourceStart: number; sourceEnd: number } | null {
  const step = patternsOf(query).flat()
    .find((pe) => stepKey(query, { kind: 'tag', label: null, sourceStart: pe.start, sourceEnd: pe.end }) === key)
  return step ? { sourceStart: step.start, sourceEnd: step.end } : null
}
