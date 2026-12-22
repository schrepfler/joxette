import type { SolModelRow } from '../../api/client'

export interface ChainStep {
  kind: 'all' | 'prefix' | 'tag' | 'gap' | 'suffix' | 'matched'
  name: string
  /** The model row, null for All and Matched. */
  row: SolModelRow | null
  /** Rounded percentage of scanned sequences and the count; null when no sequence can drop out here. */
  reach: { percent: number; count: number } | null
  /** Rounded percentage of matched sequences with events here; null on steps with a reach, or when nothing matched. */
  inMatches: number | null
  /** Points lost since the previous shown reach, on the one step with the largest loss. */
  drop: number | null
}

const percentOf = (count: number, of: number) => (of > 0 ? Math.round((100 * count) / of) : 0)

/** The model as a chain: All, the model's rows, Matched. */
export function modelChain(model: SolModelRow[], total: number, matched: number): ChainStep[] {
  const reachOf = (count: number) => ({ percent: percentOf(count, total), count })
  const step = (kind: ChainStep['kind'], name: string, row: SolModelRow | null, reach: ChainStep['reach']): ChainStep =>
    ({ kind, name, row, reach, inMatches: null, drop: null })
  const steps = [
    step('all', 'All', null, reachOf(total)),
    ...model.map((row) => {
      const name = row.kind === 'prefix' ? 'Prefix' : row.kind === 'suffix' ? 'Suffix' : row.label ?? 'Unnamed'
      // an older server sends no `reached`
      const canDrop = !row.optional && row.reached !== undefined
      const s = step(row.kind, name, row, canDrop ? reachOf(row.reached) : null)
      if (!canDrop && matched > 0) s.inMatches = percentOf(row.count, matched)
      return s
    }),
    step('matched', 'Matched', null, reachOf(matched)),
  ]
  let previous = steps[0].reach!
  let largest = 0
  let marked: ChainStep | null = null
  let points = 0
  for (const s of steps.slice(1)) {
    if (s.reach === null) continue
    const lost = previous.count - s.reach.count
    if (lost > largest) {
      largest = lost
      marked = s
      points = previous.percent - s.reach.percent
    }
    previous = s.reach
  }
  if (marked !== null && points > 0) marked.drop = points
  return steps
}
