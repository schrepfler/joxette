import { describe, expect, it } from 'vitest'
import type { SolBatchResult, SolModelRow, SolSegment, SolSequenceExample } from '../../api/client'
import { elementRefFor, menuItems, nodeForSegment, runMenuItems, STALE_REASON, type MenuContext, type MenuLayout } from './elementMenus'
import type { SeqElement } from '../stream/sequenceLayout'
import { EMPTY_SUNBURST, EXAMPLE_EXTRAS, withWholePiece, recordedOf, builtInRecipes, savedRecipe } from './testFixtures'

const QUERY = 'match search_page >> * >> checkout'
const seg = (kind: SolSegment['kind'], label: string | null, element: number | null, from: number, to: number): SolSegment => ({
  kind, label, element, from, to, count: to - from, firstTs: null, lastTs: null, originalMs: 0, replayedMs: 0,
})
const example = (entityId: string): SolSequenceExample => withWholePiece({
  entityId, events: ['home', 'search_page', 'a', 'click', 'b', 'checkout'], tags: {}, matched: true, truncated: false,
  segments: [seg('prefix', null, null, 0, 1), seg('tag', 'search_page', 0, 1, 2), seg('gap', null, 1, 2, 5), seg('tag', 'checkout', 2, 5, 6)],
  timestamps: [], originalTotalMs: 0, replayedTotalMs: 0, ...EXAMPLE_EXTRAS,
})
const row = (kind: SolModelRow['kind'], label: string | null, element: number, sourceStart: number | null, sourceEnd: number | null): SolModelRow => ({
  label, gap: kind === 'gap', count: 1, kind, element, sourceStart, sourceEnd, medianOriginalMs: null, p90OriginalMs: null, reached: 1, optional: kind === 'gap',
})
const result = (model: SolModelRow[], ids = ['o1']): SolBatchResult => ({
  totalSequences: 1, entityTotal: 1, matchedSequences: 1, model, examples: ids.map(example),
  originalTotalMs: 0, replayedTotalMs: 0, matchOperation: 0, params: [], next: [], sunburst: EMPTY_SUNBURST,
})
const MODEL = [row('tag', 'search_page', 0, 6, 17), row('gap', null, 1, 21, 22), row('tag', 'checkout', 2, 26, 34)]
const ctx = (over: Partial<MenuContext> = {}): MenuContext => ({
  query: QUERY, resultQuery: QUERY, result: result(MODEL), entityType: 'order', ...over,
})
const byLabel = (items: ReturnType<typeof menuItems>, label: string) => items.find((i) => i.label === label)!

describe('menuItems', () => {
  it('offers a gap fold its items in order', () => {
    const items = menuItems({ kind: 'fold', row: 0, segment: 2 }, ctx(), new Set([1]))
    expect(items.map((i) => i.label)).toEqual(['Expand in every row', 'Show its events in Barcode', 'Timing for this gap…', 'Name this gap'])
    expect(items[0]).toMatchObject({ group: 'view', action: { type: 'fold', element: 1, folded: false } })
    expect(byLabel(items, 'Name this gap').preview).toBe('match search_page >> Gap1()* >> checkout')
    expect(menuItems({ kind: 'bar', row: 0, segment: 2 }, ctx(), new Set())[0].label).toBe('Fold in every row')
  })

  it('handles a chip inside the gap', () => {
    const items = menuItems({ kind: 'chip', row: 0, segment: 2, index: 3 }, ctx(), new Set())
    const add = byLabel(items, 'Add to pattern here')
    expect(add.disabledReason).toBeUndefined()
    expect(add.action).toEqual({ type: 'edit', edit: { changes: [{ from: 21, to: 22, insert: '* >> click >> *' }] } })
    expect(byLabel(items, 'Remove click events').disabledReason).toBe('SOL removes pattern elements, not single events')
    expect(byLabel(items, 'Only sessions with click').preview).toBe("filter 'click' in SEQ.name")
    expect(items[0]).toMatchObject({ label: 'Open message', action: { type: 'open-message', entityId: 'o1', index: 3 } })
  })

  it('removes the events of a single-event tag and names it', () => {
    const items = menuItems({ kind: 'chip', row: 0, segment: 1, index: 1 }, ctx(), new Set())
    const rm = byLabel(items, 'Remove search_page events')
    expect(rm.preview).toBe('replace Search_page with null')
    expect(rm.action).toMatchObject({ type: 'edit', edit: { tag: 'Search_page', changes: [{ insert: 'Search_page(search_page)' }, { insert: '\nreplace Search_page with null' }] } })
  })

  it('offers what follows an event, unless the pattern has it there or it is the end', () => {
    const c = ctx()
    const next = (event: string, share: number) => ({ event, count: 1, share })
    c.result.next = [
      { element: 0, event: 'search_page', next: [next('a', 0.6), next('(end)', 0.3), next('b c', 0.1)] },
      { element: 1, event: 'b', next: [next('checkout', 1)] },
    ]
    const labels = (el: SeqElement, of = c) => menuItems(el, of, new Set()).filter((i) => i.group === 'next').map((i) => [i.label, i.preview])
    const expected = [['Then a · 60%', 'match search_page >> a >> * >> checkout'], ['Then b c · 10%', "match search_page >> 'b c' >> * >> checkout"]]
    expect(labels({ kind: 'chip', row: 0, segment: 1, index: 1 })).toEqual(expected)
    expect(labels({ kind: 'bar', row: 0, segment: 1 })).toEqual(expected)
    expect(labels({ kind: 'chip', row: 0, segment: 2, index: 4 })).toEqual([])
    expect(labels({ kind: 'bar', row: 0, segment: 1 }, { ...c, resultQuery: 'match x' })).toEqual([])
  })

  it('a run is looked for, dropped or added only when its events were recorded right after each other', () => {
    const c = ctx()
    const ex = c.result.examples[0]
    ex.recorded = recordedOf(ex.events)
    ex.sources = [0, 1, 2, 3, 4, 5]
    const run = (from: number, to: number, segment: number) =>
      Array.from({ length: to - from }, (_, i) => ({ kind: 'chip' as const, row: 0, segment, index: from + i }))
    const items = runMenuItems(run(2, 4, 2), c, [{ example: 0, piece: null }], [savedRecipe('r', 'Mine', 'filter MATCHED', ['run'])])
    expect(items.map((i) => [i.label, i.disabledReason])).toEqual([
      ['Only sessions with this run', undefined], ['Drop sessions with this run', undefined], ['Add these events to the pattern', undefined],
      ['Mine', undefined], ['Manage recipes…', undefined],
    ])
    expect(items[0].preview).toBe('match a >> click')
    expect(items[2].preview).toBe('match search_page >> * >> a >> click >> * >> checkout')
    ex.sources[3] = 4
    expect(runMenuItems(run(2, 4, 2), c, [{ example: 0, piece: null }]).every((i) => i.disabledReason !== undefined)).toBe(true)
  })

  it('disables range-based sol items while the preview is stale, keeping view items', () => {
    const stale = ctx({ resultQuery: 'match search_page' })
    for (const el of [
      { kind: 'chip', row: 0, segment: 2, index: 3 }, { kind: 'bar', row: 0, segment: 1 }, { kind: 'fold', row: 0, segment: 2 },
    ] as const) {
      for (const i of menuItems(el, stale, new Set())) {
        if (i.group === 'view') expect(i.disabledReason).toBeUndefined()
        else if (['add-to-pattern', 'timing', 'timing-from', 'timing-gap', 'name-gap', 'rename', 'remove-from-pattern'].includes(i.id)) {
          expect(i.disabledReason, i.label).toBe(STALE_REASON)
        }
      }
    }
  })

  it('offers the edits for events and ids that need quotes', () => {
    const q = "match 'orders.events' >> * >> A('it''s)')"
    const named = ctx({
      query: q, resultQuery: q,
      result: result([row('tag', 'orders.events', 0, 6, 21), row('gap', null, 1, 25, 26), row('tag', 'A', 2, 30, q.length)]),
    })
    named.result.examples[0].events = ['x y', 'orders.events', 'a', 'b.c', 'b', "it's)"]
    const chip = (segment: number, index: number) => menuItems({ kind: 'chip', row: 0, segment, index }, named, new Set())
    expect(byLabel(chip(2, 3), 'Add to pattern here').preview).toBe("match 'orders.events' >> * >> 'b.c' >> * >> A('it''s)')")
    expect(byLabel(chip(0, 0), 'Add to pattern here').preview).toBe("match 'x y' >> * >> 'orders.events' >> * >> A('it''s)')")
    expect(byLabel(chip(2, 3), 'Only sessions with b.c').preview).toBe("filter 'b.c' in SEQ.name")
    expect(byLabel(chip(1, 1), 'Remove orders.events events')).toMatchObject({
      preview: 'replace Orders_events with null', action: { edit: { changes: [{ insert: "Orders_events('orders.events')" }, {}] } },
    })
    expect(byLabel(chip(3, 5), "Remove it's) events").preview).toBe('replace A with null')
    const bar = (segment: number) => byLabel(menuItems({ kind: 'bar', row: 0, segment }, named, new Set()), 'Rename tag')
    expect(bar(1).disabledReason).toBe('Name the element first')
    expect(bar(3).disabledReason).toBeUndefined()
  })

  it('quotes an entity id', () => {
    const items = menuItems({ kind: 'row', row: 0 }, ctx({ result: result(MODEL, ["o'1"]) }), new Set())
    expect(items.map((i) => i.label)).toEqual(['Open entity', 'Replay just this entity…', 'Exclude this entity'])
    expect(byLabel(items, 'Exclude this entity').preview).toBe("filter SEQ.entity_id != 'o''1'")
    expect(byLabel(menuItems({ kind: 'row', row: 0 }, ctx(), new Set()), 'Exclude this entity').preview).toBe("filter SEQ.entity_id != 'o1'")
  })

  it('disables range-based items for an element without a position', () => {
    const noPos = ctx({ result: result([row('tag', 'search_page', 0, null, null), MODEL[1], MODEL[2]]) })
    expect(elementRefFor(noPos, 0)).toBeNull()
    const items = menuItems({ kind: 'bar', row: 0, segment: 1 }, noPos, new Set())
    expect(items.filter((i) => i.group === 'sol').map((i) => i.disabledReason)).toEqual(Array(4).fill('This element has no position in the query'))
  })

  it('offers a tag bar timing, rename (named only) and removal', () => {
    const items = menuItems({ kind: 'bar', row: 0, segment: 1 }, ctx(), new Set())
    expect(items.map((i) => i.label)).toEqual(['Show in Paths', 'Timing for this tag…', 'Timing from here on…', 'Rename tag', 'Remove from pattern'])
    expect(byLabel(items, 'Rename tag').disabledReason).toBe('Name the element first')
    const named = ctx({ query: 'match Search_page(search_page) >> * >> checkout', resultQuery: 'match Search_page(search_page) >> * >> checkout',
      result: result([row('tag', 'Search_page', 0, 6, 33), MODEL[1], MODEL[2]]) })
    expect(byLabel(menuItems({ kind: 'bar', row: 0, segment: 1 }, named, new Set()), 'Rename tag').action).toMatchObject({ type: 'rename' })
  })

  it('offers prefix bars a timing and a drop item, and a chip without a segment only Open message', () => {
    const items = menuItems({ kind: 'bar', row: 0, segment: 0 }, ctx(), new Set())
    expect(items.map((i) => i.label)).toEqual(['Timing…', "Don't replay the prefix"])
    expect(items[0].action).toEqual({ type: 'timing', target: 'PREFIX', scope: 'this' })
    expect(items[1].preview).toBe('replace PREFIX with null')
    const c = ctx()
    c.result.examples[0].segments = []
    expect(menuItems({ kind: 'chip', row: 0, segment: -1, index: 2 }, c, new Set()).map((i) => i.label)).toEqual(['Open message'])
  })

  it('adds a prefix chip before the first element', () => {
    const items = menuItems({ kind: 'chip', row: 0, segment: 0, index: 0 }, ctx(), new Set())
    expect(byLabel(items, 'Add to pattern here').action).toEqual({ type: 'edit', edit: { changes: [{ from: 6, to: 6, insert: 'home >> * >> ' }] } })
  })
})

describe('a later occurrence of an element occurrence 0 skipped', () => {
  it('itsBarResolvesToTheOccurrencesElement', () => {
    // occurrence 0 took no events for the gap (element 1): no segment; occurrence 1's gap took `g`
    const ex: SolSequenceExample = withWholePiece({
      ...example('o1'), events: ['search_page', 'checkout', 'search_page', 'g', 'checkout', 's'],
      segments: [seg('tag', 'search_page', 0, 0, 1), seg('tag', 'checkout', 2, 1, 2), seg('suffix', null, null, 2, 6)],
      occurrences: [
        { occurrence: 1, kind: 'tag', label: 'search_page', element: 0, from: 2, to: 3 },
        { occurrence: 1, kind: 'gap', label: null, element: 1, from: 3, to: 4 },
        { occurrence: 1, kind: 'tag', label: 'checkout', element: 2, from: 4, to: 5 },
      ],
    })
    const c = ctx({ result: { ...result(MODEL), examples: [ex] } })
    const items = menuItems({ kind: 'bar', row: 0, segment: 3, occurrence: 1 }, c, new Set())
    expect(items.map((i) => i.label).slice(0, 2)).toEqual(['Fold in every row', 'Show its events in Barcode'])
    expect(items[0]).toMatchObject({ action: { type: 'fold', element: 1, folded: true } })
  })
})

describe('show-in and recorded items', () => {
  it('mapsTheLaidRowToItsExampleThroughTheLayoutRows', () => {
    const two = ctx({ result: result(MODEL, ['o1', 'o2']) })
    const layout = { mode: 'full' as const, openEdges: new Set<never>(), rows: [{ example: 1, piece: 0 }, { example: 1, piece: 1 }] }
    const open = (r: number) => byLabel(menuItems({ kind: 'row', row: r }, two, new Set(), layout), 'Open entity').action
    expect(open(0)).toEqual({ type: 'open-entity', entityId: 'o2' })
    expect(open(1)).toEqual({ type: 'open-entity', entityId: 'o2' })
    expect(menuItems({ kind: 'row', row: 2 }, two, new Set(), layout)).toEqual([])
    expect(byLabel(menuItems({ kind: 'bar', row: 1, segment: 1 }, two, new Set(), layout), 'Show in Paths').action)
      .toEqual({ type: 'show-in', tab: 'paths', element: 0, row: 1, example: 1, segment: 1 })
  })

  it('tagBarOffersShowInSunburst', () => {
    const items = menuItems({ kind: 'bar', row: 0, segment: 1 }, ctx(), new Set())
    expect(byLabel(items, 'Show in Paths')).toMatchObject({
      group: 'view', action: { type: 'show-in', tab: 'paths', element: 0, row: 0, segment: 1 },
    })
    expect(items.some((i) => i.label === 'Show its events in Barcode')).toBe(false)
  })

  it('gapOffersShowInBarcode', () => {
    for (const kind of ['bar', 'fold'] as const) {
      const items = menuItems({ kind, row: 0, segment: 2 }, ctx(), new Set())
      expect(byLabel(items, 'Show its events in Barcode')).toMatchObject({
        group: 'view', action: { type: 'show-in', tab: 'barcode', element: 1, row: 0, segment: 2 },
      })
    }
  })

  it('gapWithoutAPatternElementDisablesShowInBarcode', () => {
    const c = ctx()
    c.result.examples[0].segments[2] = seg('gap', null, null, 2, 5)
    for (const el of [{ kind: 'bar', row: 0, segment: 2 }, { kind: 'fold', row: 0, segment: 2 }] as const) {
      expect(byLabel(menuItems(el, c, new Set()), 'Show its events in Barcode').disabledReason)
        .toBe('This gap has no pattern element')
    }
  })

  it('removedRecordedChipOnlyOpensMessage', () => {
    const items = menuItems({ kind: 'chip', row: 0, segment: -1, index: -1, recorded: 1 }, ctx(), new Set())
    expect(items.map((i) => i.label)).toEqual(['Open message'])
  })

  it('recordedChipGetsTheReshapedChipItems', () => {
    const rec = menuItems({ kind: 'chip', row: 0, segment: 2, index: 3, recorded: 4 }, ctx(), new Set())
    const plain = menuItems({ kind: 'chip', row: 0, segment: 2, index: 3 }, ctx(), new Set())
    expect(rec.map((i) => i.label)).toEqual(plain.map((i) => i.label))
  })
})

describe('nodeForSegment', () => {
  it('nodeForSegmentSkipsPrefixEvents', () => {
    const ex = example('o1')
    ex.segments = [{ ...seg('prefix', null, null, 0, 2), count: 2 }, seg('tag', 'a', 0, 2, 3), seg('gap', null, 1, 3, 5), seg('tag', 'b', 2, 5, 6), seg('suffix', null, null, 6, 7)]
    ex.pathNodes = [10, 11, 12, 13, 14, 15]
    ex.recordedPathNodes = [20, 21, 22, 23, 24, 25]
    expect(nodeForSegment(ex, 1, 'replayed')).toBe(12)
    expect(nodeForSegment(ex, 3, 'replayed')).toBe(14)
    expect(nodeForSegment(ex, 0, 'replayed')).toBe(10)
    expect(nodeForSegment(ex, 4, 'replayed')).toBe(15)
    expect(nodeForSegment(ex, 9, 'replayed')).toBeNull()
    ex.pathNodes = []
    expect(nodeForSegment(ex, 1, 'replayed')).toBeNull()
  })

  it('recordedViewMirrorsTheServersRecordedSteps', () => {
    // replace PREFIX with null: no reshaped prefix, two recorded prefix events, then the tag.
    const ex = example('o1')
    ex.events = ['a']
    ex.segments = [seg('tag', 'a', 0, 0, 1)]
    ex.recorded = recordedOf(['p1', 'p2', 'a'])
    ex.sources = [2]
    ex.pathNodes = [10]
    ex.recordedPathNodes = [20, 21, 22]
    expect(nodeForSegment(ex, 0, 'recorded')).toBe(22)
    expect(nodeForSegment(ex, 0, 'replayed')).toBe(10)
  })

  it('prunedPathFallsBackToTheDeepestKeptAncestor', () => {
    const ex = example('o1')
    ex.pathNodes = [10, 11]   // the server pruned the gap's node and below
    expect(nodeForSegment(ex, 2, 'replayed')).toBeNull()
    expect(nodeForSegment(ex, 2, 'replayed', { orAncestor: true })).toBe(11)
    expect(nodeForSegment(ex, 3, 'replayed', { orAncestor: true })).toBe(11)
    expect(nodeForSegment(ex, 1, 'replayed', { orAncestor: true })).toBe(11)
    ex.pathNodes = []
    expect(nodeForSegment(ex, 2, 'replayed', { orAncestor: true })).toBeNull()
  })

  it('replayedViewSkipsEmptyElementSegments', () => {
    const ex = example('o1')
    ex.segments = [seg('tag', 'a', 0, 0, 1), seg('gap', null, 1, 1, 1), seg('tag', 'b', 2, 1, 2)]
    ex.pathNodes = [10, 11]
    expect(nodeForSegment(ex, 2, 'replayed')).toBe(11)
  })

  describe('edge folds', () => {
    it('an edge fold chip offers Unfold prefix', () => {
      const items = menuItems({ kind: 'fold', row: 0, segment: -1, edge: 'prefix' }, ctx(), new Set(),
        { mode: 'both', openEdges: new Set() })
      expect(items[0]).toMatchObject({ label: 'Unfold prefix', group: 'view', action: { type: 'foldEdge', edge: 'prefix', folded: false } })
      expect(menuItems({ kind: 'fold', row: 0, segment: -1, edge: 'suffix' }, ctx(), new Set(),
        { mode: 'fold', openEdges: new Set() })[0].label).toBe('Unfold suffix')
    })

    it('a prefix chip of an unfolded prefix offers Fold prefix in fold mode', () => {
      const items = menuItems({ kind: 'chip', row: 0, segment: 0, index: 0 }, ctx(), new Set(),
        { mode: 'fold', openEdges: new Set(['prefix']) })
      expect(byLabel(items, 'Fold prefix')).toMatchObject({ group: 'view', action: { type: 'foldEdge', edge: 'prefix', folded: true } })
      const bar = menuItems({ kind: 'bar', row: 0, segment: 0 }, ctx(), new Set(), { mode: 'both', openEdges: new Set(['prefix']) })
      expect(bar.map((i) => i.label)).toContain('Fold prefix')
    })

    it.each([['full'], ['align']] as const)('offers no edge items in %s mode', (mode) => {
      for (const el of [{ kind: 'chip', row: 0, segment: 0, index: 0 }, { kind: 'bar', row: 0, segment: 0 }] as const) {
        const labels = menuItems(el, ctx(), new Set(), { mode, openEdges: new Set(['prefix']) }).map((i) => i.label)
        expect(labels.some((l) => /fold prefix/i.test(l))).toBe(false)
      }
    })
  })
})

describe('recipes in the menus', () => {
  const recipes = [...builtInRecipes(), savedRecipe('mine', 'Mine', 'filter MATCHED', ['row', 'prefix', 'suffix'])]
  const of = (el: SeqElement, over: Partial<MenuContext> = {}, layout?: MenuLayout) =>
    menuItems(el, ctx(over), new Set(), layout, recipes).filter((i) => i.group === 'recipe')
  const STEP = ['Keep only entities where…', 'Start at search_page', 'Stop after search_page', 'Keep only slow or fast matches…']
  const MANAGE = 'Manage recipes…'

  it.each([
    ['a bar of a step', { kind: 'bar', row: 0, segment: 1 }, [...STEP, MANAGE]],
    ['an event of a step', { kind: 'chip', row: 0, segment: 1, index: 1 }, [...STEP, 'Remove repeats of search_page', MANAGE]],
    ['a gap fold', { kind: 'fold', row: 0, segment: 2 }, [MANAGE]],
    ['an event in a gap', { kind: 'chip', row: 0, segment: 2, index: 3 }, ['Remove repeats of click', MANAGE]],
    ['an event in the prefix', { kind: 'chip', row: 0, segment: 0, index: 0 }, ['Remove repeats of home', MANAGE]],
    ['the prefix bar', { kind: 'bar', row: 0, segment: 0 }, ['Mine', MANAGE]],
    ['an edge fold', { kind: 'fold', row: 0, segment: 0, edge: 'prefix' }, ['Mine', MANAGE]],
    ['a row', { kind: 'row', row: 0 }, ['Mine', MANAGE]],
    ['an event the query removed', { kind: 'chip', row: 0, segment: 1, index: -1, recorded: 1 }, []],
  ] as const)('%s', (_, el, labels) => {
    expect(of(el as SeqElement).map((i) => i.label)).toEqual(labels)
  })

  it('gives a recorded event that was kept the recipes of its reshaped one', () => {
    expect(of({ kind: 'chip', row: 0, segment: 1, index: 1, recorded: 1 }).map((i) => i.label))
      .toEqual([...STEP, 'Remove repeats of search_page', MANAGE])
  })

  it('writes the recipe against the clicked step, after the element\'s own items', () => {
    const items = menuItems({ kind: 'bar', row: 0, segment: 3 }, ctx(), new Set(), undefined, recipes)
    expect(items[0].group).toBe('view')
    expect(items.find((i) => i.label === 'Start at checkout')!.preview).toBe('replace before(Checkout) with null')
  })

  it('has no recipe group without recipes', () => {
    expect(menuItems({ kind: 'bar', row: 0, segment: 1 }, ctx(), new Set()).some((i) => i.group === 'recipe')).toBe(false)
  })
})
