import type { MatcherConfig, ReplaceMatcherEntry } from '../api/client'

/** A stored matcher as a PUT …/matchers entry (the server keeps the id). */
export function toEntry(m: MatcherConfig): ReplaceMatcherEntry {
  return { id: m.id, messageType: m.messageType ?? null, idSource: m.idSource, idExpression: m.idExpression }
}

/** The list with the matcher at `index` moved one place up (-1) or down (+1), as PUT entries; null at the ends. */
export function moveMatcher(list: MatcherConfig[], index: number, delta: -1 | 1): ReplaceMatcherEntry[] | null {
  const target = index + delta
  if (index < 0 || index >= list.length || target < 0 || target >= list.length) return null
  const next = [...list]
  const [moved] = next.splice(index, 1)
  next.splice(target, 0, moved)
  return next.map(toEntry)
}

/** PUT entries as the matcher list the server will hold: list order with ordinals renumbered (for optimistic display). */
export function fromEntries(entries: ReplaceMatcherEntry[]): MatcherConfig[] {
  return entries.map((e, ordinal) => ({ ...e, ordinal }))
}

/** How a matcher shows: its name, or `#<position>` (1-based) when unnamed — as `/timeline/matchers` labels it. */
export function matcherLabel(m: MatcherConfig): string {
  return m.messageType || `#${(m.ordinal ?? 0) + 1}`
}
