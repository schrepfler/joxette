// Menu items for the sequence canvas elements. Pure: each item carries the SOL edit it would
// write (never applied here) and a preview line; the caller applies or opens the dialog.
import type { SolBatchResult, SolRecipe, SolSequenceExample } from '../../api/client'
import { segmentAt, type LayoutMode, type RowRef, type SeqEdge, type SeqElement, type SeqView } from '../stream/sequenceLayout'
import {
  addToPattern, describeElement, dropPrefix, excludeEntity, isRefusal, nameElement, onlySessionsWith, removeElementEvents,
  removeFromPattern, type ElementRef, type SolEdit, type TimingScope, type TextChange,
} from './solEdits'
import { recipeItems, type RecipeClick } from './solRecipes'

export interface MenuContext { query: string; resultQuery: string | null; result: SolBatchResult; entityType: string }
export type MenuAction =
  | { type: 'edit'; edit: SolEdit }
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
  /** `row`: the laid row the menu opened on; `example`: the example it shows. */
  | { type: 'show-in'; tab: 'barcode' | 'paths'; element: number | null; row: number; example: number; segment: number }
export interface MenuItem {
  id: string
  label: string
  group: 'view' | 'sol' | 'recipe'
  /** A recipe somebody saved, not a built-in one. */
  saved?: boolean
  preview?: string
  disabledReason?: string
  action: MenuAction
}

/** A menu item of the sunburst: the element items' actions plus zooming and filtering the examples. */
export type SunMenuAction = MenuAction | { type: 'zoom'; id: number } | { type: 'filter-examples'; id: number }
export interface SunMenuItem extends Omit<MenuItem, 'action'> { action: SunMenuAction }

export const STALE_REASON = 'Preview is for an earlier query — wait for it to refresh'
export const NO_POSITION_REASON = 'This element has no position in the query'
export const NO_ELEMENT_GAP_REASON = 'This gap has no pattern element'
const NOT_SINGLE_EVENT = 'SOL removes pattern elements, not single events'

export const isStale = (ctx: MenuContext): boolean => ctx.resultQuery !== ctx.query

export function elementRefFor(ctx: MenuContext, element: number): ElementRef | null {
  const row = ctx.result.model.find((r) => r.element === element)
  if (!row || row.sourceStart === null || row.sourceEnd === null) return null
  return { kind: row.kind === 'gap' ? 'gap' : 'tag', label: row.label, sourceStart: row.sourceStart, sourceEnd: row.sourceEnd }
}

function applyChanges(query: string, changes: TextChange[]): { text: string; at: number } {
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

/** A SOL item from an edit or refusal; `rangeBased` items are disabled while the preview is stale. */
export function solItem(id: string, label: string, ctx: MenuContext, rangeBased: boolean,
  make: () => SolEdit | { refused: string } | null, noPosition = false): MenuItem {
  if (rangeBased && isStale(ctx)) return { id, label, group: 'sol', disabledReason: STALE_REASON, action: NOOP }
  if (noPosition) return { id, label, group: 'sol', disabledReason: NO_POSITION_REASON, action: NOOP }
  const r = make()
  if (r === null) return { id, label, group: 'sol', disabledReason: NO_POSITION_REASON, action: NOOP }
  if (isRefusal(r)) return { id, label, group: 'sol', disabledReason: r.refused, action: NOOP }
  return { id, label, group: 'sol', preview: previewOf(ctx.query, r), action: { type: 'edit', edit: r } }
}

export function disabled(id: string, label: string, reason: string): MenuItem {
  return { id, label, group: 'sol', disabledReason: reason, action: NOOP }
}

export function timingItem(id: string, label: string, ctx: MenuContext,
  target: ElementRef | 'PREFIX' | 'SUFFIX' | null, scope: TimingScope): MenuItem {
  const action: MenuAction = target === null ? NOOP : { type: 'timing', target, scope }
  if (target === null) return { id, label, group: 'sol', disabledReason: NO_POSITION_REASON, action }
  if (target !== 'PREFIX' && target !== 'SUFFIX' && isStale(ctx)) return { id, label, group: 'sol', disabledReason: STALE_REASON, action }
  return { id, label, group: 'sol', action }
}

const sourceText = (ctx: MenuContext, el: ElementRef) => ctx.query.slice(el.sourceStart, el.sourceEnd)
const isNamed = (ctx: MenuContext, el: ElementRef) => describeElement(sourceText(ctx, el)).named
const isSingleEvent = (ctx: MenuContext, el: ElementRef) => describeElement(sourceText(ctx, el)).single

function gapItems(ctx: MenuContext, element: number | null): MenuItem[] {
  const ref = element === null ? null : elementRefFor(ctx, element)
  return [
    // fold item is filled in by the caller (it needs the folded set)
    timingItem('timing-gap', 'Timing for this gap…', ctx, ref, 'this'),
    solItem('name-gap', 'Name this gap', ctx, true, () => {
      const r = nameElement(ctx.query, ref!)
      if (isRefusal(r)) return r
      return r.changes.length === 0 ? { refused: `Already named ${r.tag}` } : r
    }, ref === null),
  ]
}

/**
 * The row layout a menu is opened over: which mode, which edge folds the user opened, and the laid rows (`rowPlan`), which
 * map an element's `row` to its example. Without `rows` the laid rows are every example in order.
 */
export interface MenuLayout { mode: LayoutMode; openEdges: ReadonlySet<SeqEdge>; rows?: readonly RowRef[] }

const foldsEdges = (layout: MenuLayout | undefined) => layout?.mode === 'fold' || layout?.mode === 'both'
const edgeItem = (edge: SeqEdge, fold: boolean): MenuItem => ({
  id: 'fold-edge', label: `${fold ? 'Fold' : 'Unfold'} ${edge}`, group: 'view', action: { type: 'foldEdge', edge, folded: fold },
})

/** `recipes` (absent = no recipe group) follow the element's own items. */
export function menuItems(el: SeqElement, ctx: MenuContext, folded: ReadonlySet<number>, layout?: MenuLayout,
  recipes?: SolRecipe[] | 'loading' | 'failed'): MenuItem[] {
  const exampleIndex = layout?.rows ? layout.rows[el.row]?.example : el.row
  const example = exampleIndex === undefined ? undefined : ctx.result.examples[exampleIndex]
  if (!example || exampleIndex === undefined) return []
  const entityId = example.entityId
  const withRecipes = (items: MenuItem[], place: RecipeClick['place'], target: RecipeClick['target'],
    event: string | null = null): MenuItem[] =>
    recipes === undefined ? items : [...items, ...recipeItems(recipes, ctx, { place, target, event })]

  if (el.kind === 'row') {
    return withRecipes([
      { id: 'open-entity', label: 'Open entity', group: 'view', action: { type: 'open-entity', entityId } },
      { id: 'replay-entity', label: 'Replay just this entity…', group: 'view', action: { type: 'replay-entity', entityId } },
      solItem('exclude-entity', 'Exclude this entity', ctx, false, () => excludeEntity(ctx.query, entityId)),
    ], 'row', null)
  }

  // a later occurrence's element occurrence 0 took no events for resolves past `segments` (see `segmentAt`)
  const seg = segmentAt(example, el.segment)
  const openMessage = (index: number): MenuItem => ({
    id: 'open-message', label: 'Open message', group: 'view', action: { type: 'open-message', entityId, index },
  })
  // A recorded chip: a removed one has no reshaped copy; any other gets the items of its reshaped chip.
  if (el.kind === 'chip' && el.recorded !== undefined) {
    if (el.index < 0) return [openMessage(el.recorded)]
    const { recorded: _recorded, ...reshaped } = el
    return menuItems(reshaped, ctx, folded, layout, recipes)
  }
  // An edge fold: unfold it in every row, then the items of its prefix or suffix.
  if (el.kind === 'fold' && el.edge !== undefined) {
    const special = el.edge === 'prefix' ? 'PREFIX' : 'SUFFIX'
    const items: MenuItem[] = [edgeItem(el.edge, false), timingItem('timing', 'Timing…', ctx, special, 'this')]
    if (el.edge === 'prefix') {
      items.push({ id: 'drop-prefix', label: "Don't replay the prefix", group: 'sol', preview: 'replace PREFIX with null',
        action: { type: 'edit', edit: dropPrefix(ctx.query) } })
    }
    return withRecipes(items, el.edge, special)
  }
  if (el.kind === 'chip' && !seg) return [openMessage(el.index)]
  if (!seg) return []

  const ref = seg.element === null ? null : elementRefFor(ctx, seg.element)

  if (seg.kind === 'prefix' || seg.kind === 'suffix') {
    const special = seg.kind === 'prefix' ? 'PREFIX' : 'SUFFIX'
    // An edge the user unfolded folds again from any of its bars or chips (only while the mode folds edges).
    const refold = foldsEdges(layout) && layout!.openEdges.has(seg.kind) ? [edgeItem(seg.kind, true)] : []
    if (el.kind === 'chip') {
      const event = example.events[el.index]
      const ranged = ctx.result.model.filter((r) => r.sourceStart !== null && r.sourceEnd !== null)
      const firstStart = ranged.length ? Math.min(...ranged.map((r) => r.sourceStart!)) : null
      const lastEnd = ranged.length ? Math.max(...ranged.map((r) => r.sourceEnd!)) : null
      return withRecipes([
        openMessage(el.index),
        solItem('add-to-pattern', 'Add to pattern here', ctx, true, () => addToPattern(ctx.query,
          seg.kind === 'prefix' ? { kind: 'prefix', firstStart: firstStart! } : { kind: 'suffix', lastEnd: lastEnd! }, event),
        firstStart === null),
        solItem('only-sessions', `Only sessions with ${event}`, ctx, false, () => onlySessionsWith(ctx.query, event)),
        disabled('remove-events', `Remove ${event} events`, NOT_SINGLE_EVENT),
        timingItem('timing', `Timing for ${event}…`, ctx, special, 'this'),
        ...refold,
      ], seg.kind, special, event)
    }
    const items: MenuItem[] = [...refold, timingItem('timing', 'Timing…', ctx, special, 'this')]
    if (seg.kind === 'prefix') {
      items.push({ id: 'drop-prefix', label: "Don't replay the prefix", group: 'sol', preview: 'replace PREFIX with null',
        action: { type: 'edit', edit: dropPrefix(ctx.query) } })
    }
    return withRecipes(items, seg.kind, special)
  }

  if (el.kind === 'chip') {
    const event = example.events[el.index]
    const items: MenuItem[] = [openMessage(el.index)]
    items.push(seg.kind === 'tag'
      ? disabled('add-to-pattern', 'Add to pattern here', isStale(ctx) ? STALE_REASON : 'Only a gap, the prefix or the suffix takes new events')
      : solItem('add-to-pattern', 'Add to pattern here', ctx, true, () => addToPattern(ctx.query, { kind: 'gap', el: ref! }, event), ref === null))
    items.push(solItem('only-sessions', `Only sessions with ${event}`, ctx, false, () => onlySessionsWith(ctx.query, event)))
    if (seg.kind === 'tag') {
      if (ref === null) items.push(disabled('remove-events', `Remove ${event} events`, NO_POSITION_REASON))
      else if (isStale(ctx)) items.push(disabled('remove-events', `Remove ${event} events`, STALE_REASON))
      else if (!isSingleEvent(ctx, ref)) items.push(disabled('remove-events', `Remove ${event} events`, NOT_SINGLE_EVENT))
      else items.push(solItem('remove-events', `Remove ${event} events`, ctx, true, () => removeElementEvents(ctx.query, ref)))
    } else {
      items.push(disabled('remove-events', `Remove ${event} events`, NOT_SINGLE_EVENT))
    }
    items.push(timingItem('timing', `Timing for ${event}…`, ctx, ref, 'this'))
    return withRecipes(items, seg.kind, ref, event)
  }

  // bar or fold over a pattern element
  if (seg.kind === 'gap') {
    const el0 = seg.element
    const isFolded = el0 !== null && folded.has(el0)
    const foldItem: MenuItem = {
      id: 'fold', label: isFolded ? 'Expand in every row' : 'Fold in every row', group: 'view',
      action: { type: 'fold', element: el0 ?? -1, folded: !isFolded },
      ...(el0 === null ? { disabledReason: NO_POSITION_REASON } : {}),
    }
    const showIn: MenuItem = {
      id: 'show-in-barcode', label: 'Show its events in Barcode', group: 'view',
      action: { type: 'show-in', tab: 'barcode', element: el0, row: el.row, example: exampleIndex, segment: el.segment },
      ...(el0 === null ? { disabledReason: NO_ELEMENT_GAP_REASON } : {}),
    }
    return withRecipes([foldItem, showIn, ...gapItems(ctx, seg.element)], 'gap', ref)
  }
  return withRecipes([
    {
      id: 'show-in-paths', label: 'Show in Paths', group: 'view',
      action: { type: 'show-in', tab: 'paths', element: seg.element, row: el.row, example: exampleIndex, segment: el.segment },
    },
    timingItem('timing', 'Timing for this tag…', ctx, ref, 'this'),
    timingItem('timing-from', 'Timing from here on…', ctx, ref, 'from-here'),
    ref === null
      ? disabled('rename', 'Rename tag', NO_POSITION_REASON)
      : isStale(ctx)
        ? disabled('rename', 'Rename tag', STALE_REASON)
        : !isNamed(ctx, ref)
          ? disabled('rename', 'Rename tag', 'Name the element first')
          : { id: 'rename', label: 'Rename tag', group: 'sol', action: { type: 'rename', el: ref } },
    solItem('remove-from-pattern', 'Remove from pattern', ctx, true, () => removeFromPattern(ctx.query, ref!), ref === null),
  ], 'tag', ref)
}

const isElementSeg = (s: { kind: string }) => s.kind === 'tag' || s.kind === 'gap'

/**
 * The sunburst node a segment maps to. Replayed: events of prefix/suffix segments are nodes of their own, an element
 * segment with events is one node, empty ones are absent. Recorded: mirrors the server's `SolSunburst.recordedSteps`
 * (each record without a reshaped copy is its own node; runs mapping into one element segment fold into it).
 */
export function nodeForSegment(
  example: SolSequenceExample, segment: number, view: SeqView, opts: { orAncestor?: boolean } = {},
): number | null {
  const seg = example.segments[segment]
  if (!seg) return null
  const path = view === 'replayed' ? example.pathNodes : example.recordedPathNodes
  const segs = example.segments
  let position: number
  if (view === 'replayed') {
    const nonEmpty = (s: typeof seg) => !isElementSeg(s) || s.to > s.from
    if (!nonEmpty(seg)) return null
    position = segs.slice(0, segment).reduce((n, s) => n + (isElementSeg(s) ? (s.to > s.from ? 1 : 0) : s.to - s.from), 0)
  } else {
    const total = example.recorded.length
    const segOf = new Map<number, number>()
    const seen = new Set<number>()
    example.sources.forEach((j, i) => {
      if (j === null || !seen.add(j)) return
      const s = segs.findIndex((x) => i >= x.from && i < x.to)
      if (s >= 0 && isElementSeg(segs[s])) segOf.set(j, s)
    })
    // Build the server's step list as markers: a segment index (folded element) or a recorded index.
    const steps: { seg?: number; rec?: number }[] = []
    for (let j = 0; j < total;) {
      const s = segOf.get(j)
      if (s === undefined) { steps.push({ rec: j }); j++; continue }
      let end = j
      while (end + 1 < total && segOf.get(end + 1) === s) end++
      steps.push({ seg: s })
      j = end + 1
    }
    const target = isElementSeg(seg) ? { seg: segment } : { rec: example.sources[seg.from] ?? undefined }
    position = steps.findIndex((st) => (target.seg !== undefined ? st.seg === target.seg : target.rec !== undefined && st.rec === target.rec))
    if (position < 0) return null
  }
  // A path the server pruned (or cut at depth 12) stops early: its last node is the target's deepest shown ancestor.
  if (opts.orAncestor && position >= path.length) return path.length > 0 ? path[path.length - 1] : null
  return path[position] ?? null
}
