// The queries tried for an entity type, kept in this browser.

export const HISTORY_MAX = 50
/** A query that gave a result is kept once its text has stayed this long. */
export const HISTORY_AFTER_MS = 3000

const keyOf = (entityType: string) => `sol-history:${entityType}`

/** Newest first; empty when there is none or storage is off. */
export function readHistory(entityType: string): string[] {
  try {
    const stored: unknown = JSON.parse(localStorage.getItem(keyOf(entityType)) ?? '[]')
    return Array.isArray(stored) ? stored.filter((q): q is string => typeof q === 'string') : []
  } catch { return [] }
}

/** Puts `query` first, once; returns the list as it now is. */
export function addToHistory(entityType: string, query: string): string[] {
  const text = query.trim()
  const before = readHistory(entityType)
  if (text === '' || before[0] === text) return before
  const next = [text, ...before.filter((q) => q !== text)].slice(0, HISTORY_MAX)
  try { localStorage.setItem(keyOf(entityType), JSON.stringify(next)) } catch { /* storage off or full */ }
  return next
}

export function clearHistory(entityType: string): void {
  try { localStorage.removeItem(keyOf(entityType)) } catch { /* storage off */ }
}
