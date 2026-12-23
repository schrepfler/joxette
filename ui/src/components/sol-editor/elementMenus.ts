// Menu items for the sequence canvas elements. Pure: each item carries the SOL edit it would
// write (never applied here) and a preview line; the caller applies or opens the dialog.
import type { SolRecipe, SolSequenceExample } from '../../api/client'
import { compactDuration } from '../stream/streamDraw'
import { findPath } from '../stream/sunburstLayout'
import { segmentAt, type LayoutMode, type RowRef, type SeqEdge, type SeqElement, type SeqView } from '../stream/sequenceLayout'
import {
  addToPattern, describeElement, dropPrefix, excludeEntity, isRefusal, nameElement, onlySessionsWith, patternsOf,
  removeElementEvents, removeFromPattern, stepName, type ElementRef, type SolEdit, type TimingScope,
} from './solEdits'
import {
  isStale, NO_POSITION_REASON, NOOP, previewOf, STALE_REASON,
  type MenuAction, type MenuContext, type MenuItem, type RecipeClick,
} from './menuShared'
import { recipeItems } from './solRecipes'
import { addNext, entitiesWithRun } from './stepEdits'

export { NO_POSITION_REASON, previewOf, STALE_REASON, isStale }
export type { MenuAction, MenuContext, MenuItem }

/** A menu item of the sunburst: the element items' actions plus zooming and filtering the examples. */
export type SunMenuAction = MenuAction | { type: 'zoom'; id: number } | { type: 'filter-examples'; id: number }
export interface SunMenuItem extends Omit<MenuItem, 'action'> { action: SunMenuAction }

export const NO_ELEMENT_GAP_REASON = 'This gap has no pattern element'
const NOT_SINGLE_EVENT = 'SOL removes pattern elements, not single events'

export function elementRefFor(ctx: MenuContext, element: number): ElementRef | null {
  const row = ctx.result.model.find((r) => r.element === element)
  if (!row || row.sourceStart === null || row.sourceEnd === null) return null
  return { kind: row.kind === 'gap' ? 'gap' : 'tag', label: row.label, sourceStart: row.sourceStart, sourceEnd: row.sourceEnd }
}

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

/** The most next events a menu lists. */
const MAX_NEXT = 5

/** What follows `event` in the step, most frequent first, each as an addition to the pattern right after it. */
function nextItems(ctx: MenuContext, element: number | null, ref: ElementRef | null, event: string | undefined): MenuItem[] {
  if (ref === null || event === undefined || isStale(ctx)) return []
  const all = patternsOf(ctx.query).flat()
  const after = all.find((pe) => pe.start === ref.sourceStart)?.next
  const there = after ? stepName(after) : null
  const following = ctx.result.next.find((n) => n.element === element && n.event === event)?.next ?? []
  return following
    // the end of the sequence is no event, and what the pattern has there already needs no adding
    .filter((n) => n.event !== '(end)' && n.event !== there)
    .slice(0, MAX_NEXT)
    .flatMap((n): MenuItem[] => {
      const edit = addNext(ctx.query, ref, event, n.event)
      return isRefusal(edit) ? [] : [{
        id: `next-${n.event}`, label: `Then ${n.event} · ${Math.round(n.share * 100)}%`, group: 'next',
        preview: previewOf(ctx.query, edit), action: { type: 'edit', edit },
      }]
    })
}

/** How long the step takes in the scanned sequences, for its timing item. */
function stepTimes(ctx: MenuContext, element: number | null): Pick<MenuItem, 'preview'> {
  const row = element === null ? undefined : ctx.result.model.find((r) => r.element === element)
  return !row || row.medianOriginalMs === null || row.p90OriginalMs === null ? {}
    : { preview: `median ${compactDuration(row.medianOriginalMs)} · p90 ${compactDuration(row.p90OriginalMs)}` }
}

function gapItems(ctx: MenuContext, element: number | null): MenuItem[] {
  const ref = element === null ? null : elementRefFor(ctx, element)
  return [
    // fold item is filled in by the caller (it needs the folded set)
    { ...timingItem('timing-gap', 'Timing for this gap…', ctx, ref, 'this'), ...stepTimes(ctx, element) },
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
export interface MenuLayout {
  mode: LayoutMode; openEdges: ReadonlySet<SeqEdge>; rows?: readonly RowRef[]
  /** The entities whose rows are kept on top. */
  pins?: readonly string[]
}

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
    event: string | null = null): MenuItem[] => {
    if (recipes === undefined) return items
    const click: RecipeClick = { place, target, event }
    // with recipes, the element's own edits keep what they were made on, so that they can be saved as one
    const own = items.map((i): MenuItem => i.action.type === 'edit' ? { ...i, action: { ...i.action, click } } : i)
    return [...own, ...recipeItems(recipes, ctx, click)]
  }

  if (el.kind === 'row') {
    const pinned = layout?.pins?.includes(entityId) ?? false
    return withRecipes([
      ...(layout?.pins ? [{
        id: 'pin', label: pinned ? 'Unpin' : 'Pin on top', group: 'view', action: { type: 'pin', entityId, on: !pinned },
      } satisfies MenuItem] : []),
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
    const items: MenuItem[] = [openMessage(el.index), ...nextItems(ctx, seg.element, ref, event)]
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
  // counted in the replayed tree: the recorded one has the same sequences, on other paths
  const node = nodeForSegment(example, el.segment, 'replayed', { orAncestor: true })
  const onPath = node === null ? undefined : findPath(ctx.result.sunburst.replayed, node)?.at(-1)?.count
  return withRecipes([
    {
      id: 'show-in-paths', label: 'Show in Paths', group: 'view',
      ...(onPath === undefined ? {} : { preview: `${onPath} ${onPath === 1 ? 'session takes' : 'sessions take'} this path` }),
      action: { type: 'show-in', tab: 'paths', element: seg.element, row: el.row, example: exampleIndex, segment: el.segment },
    },
    ...nextItems(ctx, seg.element, ref, example.events[seg.to - 1]),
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

type Chip = Extract<SeqElement, { kind: 'chip' }>

/**
 * The menu of a run of events selected in one row, in order. A pattern reads recorded messages, so a run the query put
 * together (or took events out of) can't be looked for.
 */
export function runMenuItems(run: Chip[], ctx: MenuContext, rows: readonly RowRef[], recipes?: SolRecipe[] | 'loading' | 'failed'): MenuItem[] {
  const example = ctx.result.examples[rows[run[0]?.row]?.example]
  if (!example || run.length === 0) return []
  const recorded = run.map((c) => c.recorded ?? example.sources[c.index] ?? null)
  const together = recorded.every((r, i) => r !== null && (i === 0 || r === recorded[i - 1]! + 1))
  const events = run.map((c) => (c.recorded !== undefined ? example.recorded[c.recorded]?.event : example.events[c.index]) ?? '')
  const segs = run.map((c) => segmentAt(example, c.segment))
  const one = segs.every((s) => s !== undefined && s === segs[0]) ? segs[0]! : null
  const ref = one === null || one.element === null ? null : elementRefFor(ctx, one.element)
  const choose = (keep: boolean) => () => (together ? entitiesWithRun(ctx.query, events, keep)
    : { refused: 'These events were not recorded right after each other' })
  const items: MenuItem[] = [
    solItem('only-run', 'Only sessions with this run', ctx, false, choose(true)),
    solItem('drop-run', 'Drop sessions with this run', ctx, false, choose(false)),
  ]
  const ranged = ctx.result.model.filter((r) => r.sourceStart !== null && r.sourceEnd !== null)
  items.push(!together || one === null || one.kind === 'tag'
    ? disabled('add-to-pattern', 'Add these events to the pattern', isStale(ctx) ? STALE_REASON
      : together ? 'Select events of one gap, the prefix or the suffix' : 'These events were not recorded right after each other')
    : solItem('add-to-pattern', 'Add these events to the pattern', ctx, true, () => addToPattern(ctx.query,
      one.kind === 'gap' ? { kind: 'gap', el: ref! }
        : one.kind === 'prefix' ? { kind: 'prefix', firstStart: Math.min(...ranged.map((r) => r.sourceStart!)) }
          : { kind: 'suffix', lastEnd: Math.max(...ranged.map((r) => r.sourceEnd!)) }, events),
    one.kind === 'gap' ? ref === null : ranged.length === 0))
  if (recipes === undefined) return items
  const target = one?.kind === 'prefix' ? 'PREFIX' : one?.kind === 'suffix' ? 'SUFFIX' : ref
  return [...items, ...recipeItems(recipes, ctx, { place: 'run', target, event: null })]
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
