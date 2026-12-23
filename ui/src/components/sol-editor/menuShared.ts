// What the element menus and the recipes in them share: the items, their context and the common reasons.
import type { SolBatchResult, SolRecipe } from '../../api/client'
import type { SeqEdge } from '../stream/sequenceLayout'
import type { ElementRef, SolEdit, TextChange, TimingScope } from './solEdits'

/** What was clicked: the step (or PREFIX / SUFFIX), and the event of a chip. */
export interface RecipeClick {
  place: 'tag' | 'gap' | 'prefix' | 'suffix' | 'row' | 'run'
  target: ElementRef | 'PREFIX' | 'SUFFIX' | null
  event: string | null
}

export interface MenuContext { query: string; resultQuery: string | null; result: SolBatchResult; entityType: string }
export type MenuAction =
  /** `click`: what the menu was opened on, for saving the edit as a recipe; the Paths menu has none. */
  | { type: 'edit'; edit: SolEdit; click?: RecipeClick }
  | { type: 'timing'; target: ElementRef | 'PREFIX' | 'SUFFIX'; scope: TimingScope }
  | { type: 'rename'; el: ElementRef }
  | { type: 'fold'; element: number; folded: boolean }
  | { type: 'foldEdge'; edge: SeqEdge; folded: boolean }
  | { type: 'open-message'; entityId: string; index: number }
  | { type: 'open-entity'; entityId: string }
  | { type: 'replay-entity'; entityId: string }
  /** A recipe with blanks to fill, and what it was picked on. */
  | { type: 'recipe'; recipe: SolRecipe; click: RecipeClick }
  | { type: 'manage-recipes' }
  /** Keeps the entity's row above the others, or lets it go. */
  | { type: 'pin'; entityId: string; on: boolean }
  /** `row`: the laid row the menu opened on; `example`: the example it shows. */
  | { type: 'show-in'; tab: 'barcode' | 'paths'; element: number | null; row: number; example: number; segment: number }
export interface MenuItem {
  id: string
  label: string
  group: 'view' | 'next' | 'sol' | 'recipe'
  /** A recipe somebody saved, not a built-in one. */
  saved?: boolean
  preview?: string
  disabledReason?: string
  action: MenuAction
}

export const STALE_REASON = 'Preview is for an earlier query — wait for it to refresh'
export const NO_POSITION_REASON = 'This element has no position in the query'

export const isStale = (ctx: Pick<MenuContext, 'query' | 'resultQuery'>): boolean => ctx.resultQuery !== ctx.query

export function applyChanges(query: string, changes: TextChange[]): { text: string; at: number } {
  let text = query
  let delta = 0
  const at = changes.length ? changes[0].from : 0
  for (const c of [...changes].sort((a, b) => b.from - a.from)) text = text.slice(0, c.from) + c.insert + text.slice(c.to)
  for (const c of changes) if (c.from < at) delta += c.insert.length - (c.to - c.from)
  return { text, at: at + delta }
}

/** The SOL line an edit writes: the appended line when there is one, else the edited line. */
export function previewOf(query: string, edit: SolEdit): string | undefined {
  const appended = edit.changes.find((c) => c.insert.startsWith('\n'))
  if (appended) return appended.insert.trim()
  if (edit.changes.length === 0) return undefined
  const { text, at } = applyChanges(query, edit.changes)
  const start = text.lastIndexOf('\n', at - 1) + 1
  const end = text.indexOf('\n', at)
  return text.slice(start, end < 0 ? text.length : end).trim()
}

export const NOOP: MenuAction = { type: 'edit', edit: { changes: [] } }
