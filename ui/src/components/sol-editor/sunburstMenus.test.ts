import { describe, expect, it } from 'vitest'
import type { SolBatchResult, SolModelRow, SolSequenceExample } from '../../api/client'
import { STALE_REASON, type MenuContext } from './elementMenus'
import { sunburstMenuItems } from './sunburstMenus'
import { EXAMPLE_EXTRAS, withWholePiece, sunburstNode } from './testFixtures'

const QUERY = 'match search_page >> * >> checkout'
// 0 root > 1 home(event, prefix) > 2 search_page(tag 0) > 3 gap(1) > 4 checkout(tag 2) > 5 payment(event, suffix); 6 other under root
const tree = () => sunburstNode({
  id: 0, count: 3, children: [
    sunburstNode({ id: 1, name: 'home', kind: 'event', count: 2, children: [
      sunburstNode({ id: 2, name: 'search_page', kind: 'tag', element: 0, count: 2, children: [
        sunburstNode({ id: 3, name: '⋯', kind: 'gap', element: 1, count: 2, children: [
          sunburstNode({ id: 4, name: 'checkout', kind: 'tag', element: 2, count: 2, children: [
            sunburstNode({ id: 5, name: 'payment', kind: 'event', count: 2 })] })] })] })] }),
    sunburstNode({ id: 6, name: 'other', kind: 'event', count: 1 }),
  ],
})
const example = (id: string, path: number[]): SolSequenceExample => withWholePiece({
  entityId: id, events: [], tags: {}, matched: true, truncated: false, segments: [], timestamps: [],
  originalTotalMs: 0, replayedTotalMs: 0, ...EXAMPLE_EXTRAS, pathNodes: path, recordedPathNodes: path,
})
const row = (kind: SolModelRow['kind'], label: string | null, element: number, s: number, e: number): SolModelRow => ({
  label, gap: kind === 'gap', count: 1, kind, element, sourceStart: s, sourceEnd: e, medianOriginalMs: null, p90OriginalMs: null, reached: 1, optional: kind === 'gap',
})
const result = (): SolBatchResult => ({
  totalSequences: 3, entityTotal: 3, matchedSequences: 3,
  model: [row('tag', 'search_page', 0, 6, 17), row('gap', null, 1, 21, 22), row('tag', 'checkout', 2, 26, 34)],
  examples: [example('a', [1, 2, 3, 4, 5]), example('b', [1, 2, 3, 4]), example('c', [6])],
  originalTotalMs: 0, replayedTotalMs: 0, matchOperation: 0, params: [], next: [], sunburst: { replayed: tree(), recorded: tree() },
})
const ctx = (over: Partial<MenuContext> = {}): MenuContext => ({
  query: QUERY, resultQuery: QUERY, result: result(), entityType: 'order', ...over,
})
const byLabel = (items: ReturnType<typeof sunburstMenuItems>, label: string | RegExp) =>
  items.find((i) => (typeof label === 'string' ? i.label === label : label.test(i.label)))!

describe('sunburstMenuItems', () => {
  it('elementNodeOffersTiming', () => {
    const items = sunburstMenuItems(2, ctx(), 'replayed', 0)
    expect(byLabel(items, 'Timing for search_page…').action).toMatchObject({ type: 'timing', scope: 'this', target: { kind: 'tag', sourceStart: 6 } })
  })

  it('prefixEventNodeTimesThePrefix', () => {
    expect(byLabel(sunburstMenuItems(1, ctx(), 'replayed', 0), 'Timing for the prefix…').action).toEqual({ type: 'timing', target: 'PREFIX', scope: 'this' })
    expect(byLabel(sunburstMenuItems(5, ctx(), 'replayed', 0), 'Timing for the suffix…').action).toEqual({ type: 'timing', target: 'SUFFIX', scope: 'this' })
    expect(sunburstMenuItems(1, ctx(), 'recorded', 0).some((i) => i.label.startsWith('Timing'))).toBe(false)
  })

  it('staleDisablesKeepOnlyPath', () => {
    const items = sunburstMenuItems(2, ctx({ resultQuery: 'match x' }), 'replayed', 0)
    expect(byLabel(items, 'Keep only this path').disabledReason).toBe(STALE_REASON)
  })

  it('keepOnlyPathWritesTheEdit', () => {
    const item = byLabel(sunburstMenuItems(3, ctx(), 'replayed', 0), 'Keep only this path')
    expect(item.disabledReason).toBeUndefined()
    expect(item.preview).toBe('match start >> home >> search_page >> * >> checkout')
  })

  it('keepOnlyPathQuotesTopicNames', () => {
    const c = ctx()
    c.result.sunburst.replayed.children[0].name = 'orders.events'
    expect(byLabel(sunburstMenuItems(3, c, 'replayed', 0), 'Keep only this path').preview)
      .toBe("match start >> 'orders.events' >> search_page >> * >> checkout")
  })

  it('drops a path by a match of its own', () => {
    const item = byLabel(sunburstMenuItems(3, ctx(), 'replayed', 0), 'Drop this path')
    expect(item.action).toMatchObject({ type: 'edit', edit: { changes: [{ from: 0, to: 0,
      insert: 'match start >> home >> search_page >> ()+ >> checkout\nfilter not MATCHED\n' }] } })
    expect(byLabel(sunburstMenuItems(2, ctx(), 'recorded', 0), 'Drop this path').disabledReason).toBe('Switch to Replayed to drop a path')
  })

  it('recordedViewDisablesKeepOnlyPath', () => {
    expect(byLabel(sunburstMenuItems(2, ctx(), 'recorded', 0), 'Keep only this path').disabledReason)
      .toBe('Switch to Replayed to keep a path')
  })

  it('showInExamplesCountsShownExamples', () => {
    const items = sunburstMenuItems(2, ctx(), 'replayed', 0)
    expect(byLabel(items, 'Show these 2 in Examples')).toMatchObject({ group: 'view', action: { type: 'filter-examples', id: 2 } })
    const n = result()
    n.examples = [example('c', [6])]
    expect(byLabel(sunburstMenuItems(2, ctx({ result: n }), 'replayed', 0), /^Show these/).disabledReason)
      .toBe('None of the shown examples pass through here')
  })

  it.each([
    // [node, focus, zoom in?, zoom out to]
    [3, 0, 3, null],      // at the root: zoom in only
    [4, 3, 4, 2],         // zoomed into the gap: a drawn child zooms in, and any node zooms out to the focus's parent
    [5, 3, null, 2],      // a leaf never zooms in, but zooms out while zoomed
    [2, 1, 2, 0],         // zoomed one level: zoom out goes to the root
  ])('zoomItems node %i focus %i', (node, focus, zoomIn, zoomOut) => {
    const items = sunburstMenuItems(node, ctx(), 'replayed', focus)
    const zin = items.find((i) => i.label === 'Zoom in')
    const zout = items.find((i) => i.label === 'Zoom out')
    expect(zin?.action ?? null).toEqual(zoomIn === null ? null : { type: 'zoom', id: zoomIn })
    expect(zout?.action ?? null).toEqual(zoomOut === null ? null : { type: 'zoom', id: zoomOut })
  })

  it('keepOnlyPathDisabledWhenNothingWouldChange', () => {
    const q = 'match start >> search_page >> * >> checkout'
    const c = ctx({ query: q, resultQuery: q, result: { ...result(), model: [row('tag', 'search_page', 0, 15, 26), row('gap', null, 1, 30, 31), row('tag', 'checkout', 2, 35, 43)] } })
    const t = c.result.sunburst.replayed
    t.children = [sunburstNode({ id: 2, name: 'search_page', kind: 'tag', element: 0, count: 2, children: [
      sunburstNode({ id: 3, name: '⋯', kind: 'gap', element: 1, count: 2, children: [
        sunburstNode({ id: 4, name: 'checkout', kind: 'tag', element: 2, count: 2 })] })] })]
    expect(byLabel(sunburstMenuItems(4, c, 'replayed', 0), 'Keep only this path').disabledReason).toBe('Already narrowed to this path')
  })

  it('leafOffersNoZoomIn', () => {
    expect(sunburstMenuItems(5, ctx(), 'replayed', 0).some((i) => i.label === 'Zoom in')).toBe(false)
    expect(sunburstMenuItems(5, ctx(), 'replayed', 0).some((i) => i.label === 'Zoom out')).toBe(false)
  })
})
