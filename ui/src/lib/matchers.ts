import type { MatcherConfig } from '../api/client'

/** How a matcher shows: its name, or `#<position>` (1-based) when unnamed — as `/timeline/matchers` labels it. */
export function matcherLabel(m: MatcherConfig): string {
  return m.messageType || `#${(m.ordinal ?? 0) + 1}`
}
