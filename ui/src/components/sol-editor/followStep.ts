// An open panel holds a step of the query by its offsets, which an edit moves: it is found again in a newer preview.
import type { SolBatchResult } from '../../api/client'
import { elementRefFor } from './elementMenus'
import { patternsOf, stepName, type ElementRef } from './solEdits'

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

/**
 * What tells a step from the others whatever the offsets: its name, which of the steps of that name it is, and how many
 * there are. Null when there is no element at `ref`.
 */
export function stepKey(query: string, ref: ElementRef): string | null {
  const all = patternsOf(query).flat()
  const step = all.find((pe) => pe.start === ref.sourceStart && pe.end === ref.sourceEnd)
  if (!step) return null
  const name = stepName(step)
  const same = all.filter((pe) => stepName(pe) === name)
  return JSON.stringify([name, same.indexOf(step), same.length])
}

/** The offsets of the step `key` (see `stepKey`) in `query`; null when it isn't there. */
export function findStep(query: string, key: string): { sourceStart: number; sourceEnd: number } | null {
  const step = patternsOf(query).flat()
    .find((pe) => stepKey(query, { kind: 'tag', label: null, sourceStart: pe.start, sourceEnd: pe.end }) === key)
  return step ? { sourceStart: step.start, sourceEnd: step.end } : null
}
