// Menu items for sunburst nodes. Pure, like elementMenus.ts: SOL items carry the edit they would write.
import type { SolSunburstNode } from '../../api/client'
import type { SeqView } from '../stream/sequenceLayout'
import { findPath } from '../stream/sunburstLayout'
import {
  disabled, elementRefFor, solItem, timingItem,
  type MenuContext, type SunMenuItem,
} from './elementMenus'
import { dropPath } from './stepEdits'
import { isRefusal, keepOnlyPath, type PathStep } from './solEdits'

export const RECORDED_DROP_REASON = 'Switch to Replayed to drop a path'
export const RECORDED_KEEP_REASON = 'Switch to Replayed to keep a path'
export const NO_EXAMPLES_REASON = 'None of the shown examples pass through here'

export const pathOf = (ex: { pathNodes: number[]; recordedPathNodes: number[] }, view: SeqView): number[] =>
  view === 'replayed' ? ex.pathNodes : ex.recordedPathNodes

const isElementNode = (n: SolSunburstNode) => n.kind === 'tag' || n.kind === 'gap'

export function sunburstMenuItems(nodeId: number, ctx: MenuContext, view: SeqView, focus: number): SunMenuItem[] {
  const root = ctx.result.sunburst[view]
  const path = findPath(root, nodeId)
  if (!path || path.length === 0) return []
  const node = path[path.length - 1]
  const items: SunMenuItem[] = []

  if (isElementNode(node) && node.element !== null) {
    items.push(timingItem('timing', `Timing for ${node.name}…`, ctx, elementRefFor(ctx, node.element), 'this'))
  } else if (node.kind === 'event' && view === 'replayed') {
    // The rule applies to the whole prefix or suffix, not to this event.
    const afterElement = path.slice(0, -1).some(isElementNode)
    items.push(timingItem('timing', afterElement ? 'Timing for the suffix…' : 'Timing for the prefix…', ctx,
      afterElement ? 'SUFFIX' : 'PREFIX', 'this'))
  }

  const k = ctx.result.examples.filter((ex) => pathOf(ex, view).includes(nodeId)).length
  items.push({
    id: 'filter-examples', label: `Show these ${k} in Examples`, group: 'view',
    ...(k === 0 ? { disabledReason: NO_EXAMPLES_REASON } : {}),
    action: { type: 'filter-examples', id: nodeId },
  })

  if (view === 'recorded') {
    items.push(disabled('keep-path', 'Keep only this path', RECORDED_KEEP_REASON), disabled('drop-path', 'Drop this path', RECORDED_DROP_REASON))
  } else {
    const ranged = ctx.result.model.filter((r) => r.sourceStart !== null && r.sourceEnd !== null)
    const elements = ranged.filter((r) => r.element !== null).map((r) => r.element!)
    const steps: PathStep[] = path.map((n) => ({
      name: n.name, kind: n.kind === 'tag' || n.kind === 'gap' ? n.kind : 'event', element: n.element,
    }))
    items.push(solItem('keep-path', 'Keep only this path', ctx, true, () => {
      const edit = keepOnlyPath(ctx.query, steps, {
        firstStart: Math.min(...ranged.map((r) => r.sourceStart!)),
        lastEnd: Math.max(...ranged.map((r) => r.sourceEnd!)),
        elements,
      })
      return !isRefusal(edit) && edit.changes.length === 0 ? { refused: 'Already narrowed to this path' } : edit
    }, ranged.length === 0))
    items.push(solItem('drop-path', 'Drop this path', ctx, true, () => dropPath(ctx.query, steps, { elements }), ranged.length === 0))
  }

  // The centre (the focus) is never a hit or list item, so zooming out is offered on every node while zoomed.
  if (node.children.length > 0 && nodeId !== focus) {
    items.push({ id: 'zoom-in', label: 'Zoom in', group: 'view', action: { type: 'zoom', id: nodeId } })
  }
  if (focus !== root.id) {
    const focusPath = findPath(root, focus) ?? []
    items.push({ id: 'zoom-out', label: 'Zoom out', group: 'view',
      action: { type: 'zoom', id: focusPath.length >= 2 ? focusPath[focusPath.length - 2].id : root.id } })
  }
  return items
}
