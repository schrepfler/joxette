import { describe, expect, it } from 'vitest'
import type { SolSegment, SolSequenceExample } from '../../api/client'
import { SOL_NEUTRAL, buildTagColors } from '../sol-colors'
import { EXAMPLE_EXTRAS, withWholePiece, recordedOf } from '../sol-editor/testFixtures'
import {
  BARCODE_METRICS, BAR_H, CHIP_GAP, CHIP_METRICS, CHIP_W, HEADER_W, ROW_H, elementKey, elementOrder, fieldColumns, firstRowOf,
  hitTest, layoutSequences, moveFocus, rectOf, remapRow, rowHeaderW, segmentAt, type SeqElement, type SplitView,
} from './sequenceLayout'

const STEP = CHIP_W + CHIP_GAP

const seg = (kind: SolSegment['kind'], label: string | null, element: number | null, from: number, to: number,
  originalMs = 0, replayedMs = 0): SolSegment => ({
  kind, label, element, from, to, count: to - from, firstTs: null, lastTs: null, originalMs, replayedMs,
})

function example(entityId: string, opts: { events?: string[]; truncated?: boolean } = {}): SolSequenceExample {
  const events = opts.events ?? ['home', 'search_page', 'a', 'b', 'c', 'checkout']
  return withWholePiece({
    entityId, events, tags: {}, matched: true, truncated: opts.truncated ?? false,
    segments: [
      seg('prefix', null, null, 0, 1),
      seg('tag', 'search_page', 0, 1, 2),
      seg('gap', null, 1, 2, 5, 2000, 0),
      seg('tag', 'checkout', 2, 5, 6),
    ],
    timestamps: events.map((_, i) => new Date(Date.UTC(2026, 0, 1, 0, 0, i)).toISOString()),
    originalTotalMs: 5000, replayedTotalMs: 3000, ...EXAMPLE_EXTRAS,
  })
}

const colors = buildTagColors(['search_page', 'checkout'])
const none: ReadonlySet<number> = new Set()

describe('layoutSequences', () => {
  it('lays out one chip per event at index × chip width, and a bar per segment', () => {
    const layout = layoutSequences([example('12363')], colors, none)
    expect(layout.rows).toHaveLength(1)
    const row = layout.rows[0]
    expect(row.chips.map(c => c.x)).toEqual([0, 1, 2, 3, 4, 5].map(i => HEADER_W + i * STEP))
    expect(row.chips.map(c => c.label)).toEqual(['home', 'search_page', 'a', 'b', 'c', 'checkout'])
    expect(row.bars).toHaveLength(4)
    expect(row.bars.map(b => b.label)).toEqual(['prefix', 'search_page', 'gap', 'checkout'])
    expect(row.bars[2]).toMatchObject({ x: HEADER_W + 2 * STEP, w: 3 * CHIP_W + 2 * CHIP_GAP })
    expect(layout.width).toBe(HEADER_W + 6 * STEP)
    expect(layout.height).toBe(ROW_H)
  })

  it('colours chips by the covering segment label; prefix and gaps are neutral', () => {
    const row = layoutSequences([example('1')], colors, none).rows[0]
    expect(row.chips.map(c => c.colour)).toEqual([
      SOL_NEUTRAL, colors['search_page'], SOL_NEUTRAL, SOL_NEUTRAL, SOL_NEUTRAL, colors['checkout'],
    ])
    expect(row.chips[1].el).toEqual({ kind: 'chip', row: 0, segment: 1, index: 1 })
  })

  it('gives a chip tooltip the event, its timestamp and the step from the previous one', () => {
    const row = layoutSequences([example('1')], colors, none).rows[0]
    expect(row.chips[0].tip).toBe('home · 2026-01-01T00:00:00.000Z')
    expect(row.chips[1].tip).toBe('search_page · 2026-01-01T00:00:01.000Z · dt +1.0 s')
  })

  it('folds a gap element into one double-width chip on every row', () => {
    const layout = layoutSequences([example('1'), example('2')], colors, new Set([1]))
    for (const row of layout.rows) {
      expect(row.chips).toHaveLength(4)
      const fold = row.chips[2]
      // compactDuration prints `2s` and `0s`.
      expect(fold.label).toBe('⋯ 3 events · 2s → 0s')
      expect(fold.w).toBe(2 * CHIP_W + CHIP_GAP)
      expect(fold.el.kind).toBe('fold')
      expect(row.chips[3].x).toBe(HEADER_W + 4 * STEP)
      expect(row.bars.map(b => b.label)).toEqual(['prefix', 'search_page', 'checkout'])
    }
    expect(layout.width).toBe(HEADER_W + 5 * STEP)
  })

  it('lays out only the returned events of a truncated example', () => {
    const events = Array.from({ length: 80 }, (_, i) => `e${i}`)
    const ex: SolSequenceExample = {
      ...example('t', { events, truncated: true }),
      segments: [seg('prefix', null, null, 0, 10), { ...seg('gap', null, 1, 10, 300), count: 290 }],
    }
    const row = layoutSequences([ex], colors, none).rows[0]
    expect(row.chips).toHaveLength(80)
    expect(row.bars[1]).toMatchObject({ x: HEADER_W + 10 * STEP, w: 70 * STEP - CHIP_GAP })
  })

  it('returns an empty layout for zero examples', () => {
    expect(layoutSequences([], colors, none)).toEqual({ rows: [], width: 0, height: 0, metrics: CHIP_METRICS, alignX: null, fields: [] })
  })
})

describe('hitTest', () => {
  const layout = layoutSequences([example('1'), example('2')], colors, none)
  const centre = (e: SeqElement) => {
    const r = rectOf(layout, e)
    return [r.x + r.w / 2, r.y + r.h / 2] as const
  }
  it.each([
    ['a chip', { kind: 'chip', row: 1, segment: 2, index: 3 } as SeqElement],
    ['a bar', { kind: 'bar', row: 0, segment: 1 } as SeqElement],
  ])('finds %s at its centre', (_, el) => {
    const [x, y] = centre(el)
    expect(hitTest(layout, x, y)).toEqual(el)
  })
  it('maps the header column to the row', () => {
    expect(hitTest(layout, 10, ROW_H + BAR_H)).toEqual({ kind: 'row', row: 1 })
  })
  it('returns null between rows and below the last', () => {
    expect(hitTest(layout, HEADER_W + 5, ROW_H - 1)).toBeNull()
    expect(hitTest(layout, HEADER_W + 5, 2 * ROW_H + 10)).toBeNull()
  })
})

describe('keyboard order', () => {
  const layout = layoutSequences([example('1'), example('2')], colors, none)
  it('orders the row header, then bars and chips left to right', () => {
    expect(elementOrder(layout, 0).slice(0, 5).map(elementKey)).toEqual([
      'row:0', 'bar:0:0', 'chip:0:0:0', 'bar:0:1', 'chip:0:1:1',
    ])
  })
  it('stays on the last element moving right', () => {
    const last = elementOrder(layout, 0).at(-1)!
    expect(last).toEqual({ kind: 'chip', row: 0, segment: 3, index: 5 })
    expect(moveFocus(layout, last, 'ArrowRight')).toEqual(last)
  })
  it('keeps the nearest x moving down', () => {
    expect(moveFocus(layout, { kind: 'chip', row: 0, segment: 2, index: 3 }, 'ArrowDown'))
      .toEqual({ kind: 'chip', row: 1, segment: 2, index: 3 })
    expect(moveFocus(layout, { kind: 'row', row: 0 }, 'ArrowDown')).toEqual({ kind: 'row', row: 1 })
    expect(moveFocus(layout, { kind: 'row', row: 1 }, 'ArrowDown')).toEqual({ kind: 'row', row: 1 })
  })
  it('goes to the row header on Home and the last element on End', () => {
    const chip: SeqElement = { kind: 'chip', row: 1, segment: 2, index: 3 }
    expect(moveFocus(layout, chip, 'Home')).toEqual({ kind: 'row', row: 1 })
    expect(moveFocus(layout, chip, 'End')).toEqual({ kind: 'chip', row: 1, segment: 3, index: 5 })
    expect(moveFocus(layout, chip, 'ArrowLeft')).toEqual({ kind: 'chip', row: 1, segment: 2, index: 2 })
  })
})

describe('row subsets, recorded view and barcode', () => {
  const withRecorded = (names: string[], sources: (number | null)[], segments: SolSegment[], events: string[]) => ({
    ...example('r'), events, segments, sources, recorded: recordedOf(names),
    timestamps: events.map(() => '2026-01-01T00:00:00Z'),
  })
  const tc = buildTagColors(['home', 'search'])

  it('layoutsOnlyTheGivenRowsKeepingExampleIndices', () => {
    const layout = layoutSequences([example('0'), example('1'), example('2')], colors, none, { rows: [2, 0] })
    expect(layout.rows.map(r => r.example)).toEqual([2, 0])
    expect(layout.height).toBe(2 * ROW_H)
    // `row` is the laid row index; the row's `example` names the example
    expect(layout.rows[0].chips[0].el.row).toBe(0)
    expect(hitTest(layout, 10, 0.5 * ROW_H)).toEqual({ kind: 'row', row: 0 })
    expect(moveFocus(layout, { kind: 'row', row: 0 }, 'ArrowDown')).toEqual({ kind: 'row', row: 1 })
    expect(rectOf(layout, { kind: 'row', row: 1 }).y).toBe(ROW_H)
  })

  it('recordedViewGivesEverySplitBarAUniqueKey', () => {
    // search, view, (removed), view, paid: the removed record splits the gap segment into two runs.
    const ex = withRecorded(['search', 'view', 'noise', 'view', 'paid'], [0, 1, 3, 4],
      [seg('tag', 'search', 0, 0, 1), seg('gap', null, 1, 1, 3), seg('tag', 'paid', 2, 3, 4)], ['search', 'view', 'view', 'paid'])
    const layout = layoutSequences([ex], tc, none, { view: 'recorded' })
    const bars = layout.rows[0].bars
    expect(bars).toHaveLength(4)
    const keys = bars.map(b => elementKey(b.el))
    expect(new Set(keys).size).toBe(4)
    // The first piece keeps the plain key; every piece stays reachable through elementOrder and hit-testing.
    expect(keys).toContain('bar:0:1')
    expect(bars.filter(b => b.el.kind === 'bar' && b.el.segment === 1)).toHaveLength(2)
    expect(elementOrder(layout, 0).map(elementKey).filter(k => k.startsWith('bar:'))).toEqual(keys)
  })

  it('recordedViewGivesEverySplitFoldAUniqueKey', () => {
    const ex = withRecorded(['search', 'view', 'noise', 'view', 'paid'], [0, 1, 3, 4],
      [seg('tag', 'search', 0, 0, 1), seg('gap', null, 1, 1, 3), seg('tag', 'paid', 2, 3, 4)], ['search', 'view', 'view', 'paid'])
    const layout = layoutSequences([ex], tc, new Set([1]), { view: 'recorded' })
    const folds = layout.rows[0].chips.filter(c => c.el.kind === 'fold')
    expect(folds).toHaveLength(2)
    const keys = folds.map(c => elementKey(c.el))
    expect(new Set(keys).size).toBe(2)
    expect(keys[0]).toBe('fold:0:1')
    expect(new Set(elementOrder(layout, 0).map(elementKey)).size).toBe(elementOrder(layout, 0).length)
  })

  it('recordedViewFoldCountsTheHiddenRecordedChips', () => {
    // The gap replays view@1 twice (a copy) and click@2 once: 3 reshaped events, 2 recorded chips.
    const ex = withRecorded(['search', 'view', 'click', 'paid'], [0, 1, 1, 2, 3],
      [seg('tag', 'search', 0, 0, 1), seg('gap', null, 1, 1, 4), seg('tag', 'paid', 2, 4, 5)], ['search', 'view', 'view', 'click', 'paid'])
    const fold = (view: 'replayed' | 'recorded') =>
      layoutSequences([ex], tc, new Set([1]), { view }).rows[0].chips.find(c => c.el.kind === 'fold')!
    expect(fold('replayed').label).toBe('⋯ 3 events · 0s → 0s')
    expect(fold('recorded').label).toBe('⋯ 2 events · 0s → 0s')
    expect(fold('recorded').ariaLabel).toContain('folded gap, 2 events')
  })

  it('recordedViewSplitFoldsCountTheirOwnRun', () => {
    const ex = withRecorded(['search', 'view', 'noise', 'view', 'paid'], [0, 1, 3, 4],
      [seg('tag', 'search', 0, 0, 1), seg('gap', null, 1, 1, 3), seg('tag', 'paid', 2, 3, 4)], ['search', 'view', 'view', 'paid'])
    const folds = layoutSequences([ex], tc, new Set([1]), { view: 'recorded' }).rows[0].chips.filter(c => c.el.kind === 'fold')
    expect(folds.map(f => f.label)).toEqual(['⋯ 1 event · 0s → 0s', '⋯ 1 event · 0s → 0s'])
  })

  it('firstRowOfFindsTheLaidRowOfAnExample', () => {
    const layout = layoutSequences([example('0'), example('1'), example('2'), example('3')], colors, none, { rows: [0, 3] })
    expect(firstRowOf(layout, 3)).toBe(1)
    expect(firstRowOf(layout, 2)).toBe(-1)
  })

  it('recordedViewShowsRemovedEvents', () => {
    const ex = withRecorded(['home', 'click', 'click', 'search'], [0, 3],
      [seg('tag', 'home', 0, 0, 1), seg('tag', 'search', 1, 1, 2)], ['home', 'search'])
    const row = layoutSequences([ex], tc, none, { view: 'recorded' }).rows[0]
    expect(row.chips).toHaveLength(4)
    expect(row.chips.map(c => c.removed)).toEqual([false, true, true, false])
    expect(row.chips[1].el).toMatchObject({ kind: 'chip', index: -1, recorded: 1 })
    expect(row.chips[2].el).toMatchObject({ index: -1, recorded: 2 })
    expect(row.chips[3].el).toMatchObject({ index: 1, recorded: 3 })
    expect(row.chips[3].colour).toBe(tc.search)
    expect(row.chips[1].ariaLabel).toContain(', removed by the query')
    expect(new Set(row.chips.map(c => elementKey(c.el))).size).toBe(4)
  })

  it('recordedViewShowsACopiedRecordOnce', () => {
    const ex = withRecorded(['home', 'search'], [0, 0, 1],
      [seg('tag', 'home', 0, 0, 2), seg('tag', 'search', 1, 2, 3)], ['home', 'home', 'search'])
    const row = layoutSequences([ex], tc, none, { view: 'recorded' }).rows[0]
    expect(row.chips).toHaveLength(2)
    expect(row.chips[0].el).toMatchObject({ index: 0, recorded: 0 })
    expect(row.chips[1].el).toMatchObject({ index: 2, recorded: 1 })
  })

  it('recordedViewSkipsSourcesPastTheCap', () => {
    const names = Array.from({ length: 80 }, (_, i) => `e${i}`)
    const ex = withRecorded(names, [0, 95], [seg('tag', 'home', 0, 0, 2)], ['e0', 'e95'])
    const row = layoutSequences([ex], tc, none, { view: 'recorded' }).rows[0]
    expect(row.chips).toHaveLength(80)
    expect(row.chips[0].el).toMatchObject({ index: 0 })
    expect(row.chips.filter(c => c.removed)).toHaveLength(79)
  })

  it('recordedViewKeepsARecordWhoseOnlyCopyIsPastTheCap', () => {
    // 10 synthetic events after e0 push record 70's copy to index 80, past the shown events.
    const names = Array.from({ length: 80 }, (_, i) => `e${i}`)
    const sources = [0, ...Array.from({ length: 10 }, () => null), ...Array.from({ length: 69 }, (_, i) => i + 1)]
    const ex = { ...withRecorded(names, sources, [seg('tag', 'home', 0, 0, 80)], sources.map(() => 'x')),
      recordedKept: names.map(() => true) }
    const row = layoutSequences([ex], tc, none, { view: 'recorded' }).rows[0]
    expect(row.chips[70].removed).toBe(false)
    expect(row.chips[70].el).toMatchObject({ kind: 'chip', index: -1, recorded: 70 })
    expect(row.chips[70].ariaLabel).not.toContain('removed')
    expect(row.chips.filter(c => c.removed)).toHaveLength(0)
    const flagged = { ...ex, recordedKept: names.map((_, j) => j !== 5) }
    expect(layoutSequences([flagged], tc, none, { view: 'recorded' }).rows[0].chips.map(c => c.removed).indexOf(true)).toBe(5)
  })

  it('barcodeMetricsDrawNoLabelsAndNarrowCells', () => {
    const layout = layoutSequences([example('1'), example('2')], colors, none, { metrics: BARCODE_METRICS })
    const [a, b] = layout.rows[0].chips
    expect(a.w).toBe(6)
    expect(b.x).toBe(BARCODE_METRICS.headerW + 7)
    expect(layout.metrics.labels).toBe(false)
    expect(layout.rows[1].y).toBe(14)
    expect(hitTest(layout, 10, 14 + 6)).toEqual({ kind: 'row', row: 1 })
    expect(hitTest(layout, b.x + 1, 6)).toEqual(b.el)
  })
})

describe('layout modes', () => {
  const tc = buildTagColors(['A', 'B'])
  /** `pre` prefix events, tags A×a then B×b, `suf` suffix events; one second apart. */
  function shaped(id: string, pre: number, suf: number, a = 2, b = 1): SolSequenceExample {
    const events = [
      ...Array.from({ length: pre }, (_, i) => `p${i}`), ...Array(a).fill('A'), ...Array(b).fill('B'),
      ...Array.from({ length: suf }, (_, i) => `s${i}`),
    ]
    const segments: SolSegment[] = []
    if (pre > 0) segments.push(seg('prefix', null, null, 0, pre))
    segments.push(seg('tag', 'A', 0, pre, pre + a), seg('tag', 'B', 1, pre + a, pre + a + b))
    if (suf > 0) segments.push(seg('suffix', null, null, pre + a + b, events.length))
    return {
      ...example(id), events, segments,
      timestamps: events.map((_, i) => new Date(Date.UTC(2026, 0, 1, 0, 0, i)).toISOString()),
    }
  }
  const labels = (ex: SolSequenceExample[], opts: Parameters<typeof layoutSequences>[3], r = 0) =>
    layoutSequences(ex, tc, none, opts).rows[r].chips.map(c => (c.el.kind === 'fold' ? `fold:${c.label}` : c.label))
  const firstTagX = (l: ReturnType<typeof layoutSequences>, r: number) => l.rows[r].chips.find(c => c.label === 'A')!.x

  it('fullModeIsUnchanged', () => {
    const exs = [example('1'), shaped('2', 5, 4)]
    expect(layoutSequences(exs, colors, none, { mode: 'full' })).toEqual(layoutSequences(exs, colors, none))
    expect(layoutSequences(exs, colors, none).alignX).toBeNull()
  })

  it('neverFoldsAGapAsTheSuffixWhenTheLaterTagIsPastTheCap', () => {
    // A, then a gap running to the end of the returned events: tag B lies past the server's event cap.
    const ex = shaped('e', 0, 0, 2, 0)
    ex.events = ['A', 'A', ...Array.from({ length: 10 }, (_, i) => `g${i}`)]
    ex.segments = [seg('tag', 'A', 0, 0, 2), seg('gap', null, 1, 2, 12)]
    ex.timestamps = ex.events.map((_, i) => new Date(Date.UTC(2026, 0, 1, 0, 0, i)).toISOString())
    const chips = layoutSequences([ex], tc, none, { mode: 'both' }).rows[0].chips
    expect(chips.some(c => c.el.kind === 'fold' && c.el.edge !== undefined)).toBe(false)
    // the user's own gap fold still applies
    const gapFolded = layoutSequences([ex], tc, new Set([1]), { mode: 'both' }).rows[0].chips
    expect(gapFolded.filter(c => c.el.kind === 'fold').map(c => c.el.kind === 'fold' && c.el.edge)).toEqual([undefined])
  })

  it('foldsALongPrefixAndSuffix', () => {
    const l = layoutSequences([shaped('e', 312, 40)], tc, none, { mode: 'fold' })
    const chips = l.rows[0].chips
    expect(chips.map(c => c.el.kind === 'fold' ? 'fold' : c.label)).toEqual(['fold', 'A', 'A', 'B', 'fold'])
    expect(chips[0].label).toMatch(/^⋯ 312 events · /)
    expect(chips[4].label).toMatch(/^⋯ 40 events · /)
    expect(chips[0].el).toEqual({ kind: 'fold', row: 0, segment: -1, edge: 'prefix' })
    expect(chips[4].el).toEqual({ kind: 'fold', row: 0, segment: -1, edge: 'suffix' })
    expect(chips[0].w).toBe(CHIP_METRICS.foldW)
    expect(chips[0].ariaLabel).toBe('folded prefix, 312 events, entity e')
    expect(elementKey(chips[0].el)).toBe('fold:0:-1:eprefix')
    // Header bars cover only drawn chips: no prefix/suffix bar, tag bars start after the fold.
    expect(l.rows[0].bars.map(b => b.label)).toEqual(['A', 'B'])
    expect(l.rows[0].bars[0].x).toBe(chips[1].x)
  })

  it.each([
    ['fold', 3, ['p0', 'p1', 'p2', 'A']],
    ['fold', 4, ['fold:⋯ 4 events · 3s', 'A']],
    ['both', 5, ['p0', 'p1', 'p2', 'p3', 'p4', 'A']],
    ['both', 6, ['fold:⋯ 4 events · 3s', 'p4', 'p5', 'A']],
  ] as const)('foldThreshold %s prefix %i', (mode, pre, head) => {
    const got = labels([shaped('e', pre, 0)], { mode })
    expect(got.slice(0, head.length)).toEqual(head)
  })

  it('openEdgesUnfold', () => {
    const got = labels([shaped('e', 5, 5)], { mode: 'fold', openEdges: new Set(['prefix'] as const) })
    expect(got.slice(0, 5)).toEqual(['p0', 'p1', 'p2', 'p3', 'p4'])
    expect(got[got.length - 1]).toMatch(/^fold:⋯ 5 events/)
  })

  it.each(['align', 'both'] as const)('alignsFirstTags %s', (mode) => {
    const l = layoutSequences([shaped('a', 0, 0), shaped('b', 1, 0), shaped('c', 40, 0)], tc, none, { mode })
    const xs = [0, 1, 2].map(r => firstTagX(l, r))
    expect(new Set(xs).size).toBe(1)
    expect(l.alignX).toBe(xs[0])
    expect(l.width).toBeGreaterThanOrEqual(l.alignX! + 3 * STEP)
    // bars move with their chips
    expect(l.rows[0].bars[0].x).toBe(xs[0])
  })

  it('unmatchedRowsAreFull', () => {
    const plain = { ...example('u'), segments: [] as SolSegment[] }
    const both = layoutSequences([plain, shaped('m', 10, 0)], tc, none, { mode: 'both' })
    const full = layoutSequences([plain], tc, none)
    expect(both.rows[0].chips).toEqual(full.rows[0].chips)
    expect(both.alignX).toBe(firstTagX(both, 1))
    expect(layoutSequences([plain], tc, none, { mode: 'both' }).alignX).toBeNull()
  })

  it.each(['fold', 'both'] as const)('foldsOnlyThePrefixBeforeAGapKindFirstElement %s', (mode) => {
    // `match (a|b) >> C(c)` over x×6, a, c: the first element is gap-kind, so the run before the first tag is mixed
    const events = ['x0', 'x1', 'x2', 'x3', 'x4', 'x5', 'a', 'c']
    const ex: SolSequenceExample = {
      ...example('g'), events, timestamps: events.map((_, i) => new Date(Date.UTC(2026, 0, 1, 0, 0, i)).toISOString()),
      segments: [seg('prefix', null, null, 0, 6), seg('gap', null, 0, 6, 7), seg('tag', 'C', 1, 7, 8)],
    }
    const chips = layoutSequences([ex], tc, none, { mode }).rows[0].chips
    const folded = mode === 'fold' ? 6 : 5
    expect(chips[0].el).toEqual({ kind: 'fold', row: 0, segment: -1, edge: 'prefix' })
    expect(chips[0].label).toMatch(new RegExp(`^⋯ ${folded} events · `))
    // the gap element's chip stays visible
    expect(chips.slice(1).map(c => c.label)).toEqual([...events.slice(folded, 6), 'a', 'c'])
    expect(chips.find(c => c.label === 'a')!.el).toMatchObject({ kind: 'chip', segment: 1 })
  })

  it('recordedPrefixWithRemovedRecords', () => {
    // recorded: n0 n1 x(removed) n2 n3 n4 A B; replayed drops x.
    const names = ['n0', 'n1', 'x', 'n2', 'n3', 'n4', 'A', 'B']
    const events = ['n0', 'n1', 'n2', 'n3', 'n4', 'A', 'B']
    const ex: SolSequenceExample = {
      ...example('r'), events, sources: [0, 1, 3, 4, 5, 6, 7], recorded: recordedOf(names),
      segments: [seg('prefix', null, null, 0, 5), seg('tag', 'A', 0, 5, 6), seg('tag', 'B', 1, 6, 7)],
      timestamps: events.map(() => '2026-01-01T00:00:00Z'),
    }
    const chips = layoutSequences([ex], tc, none, { view: 'recorded', mode: 'fold' }).rows[0].chips
    const folds = chips.filter(c => c.el.kind === 'fold')
    expect(folds).toHaveLength(1)
    expect(folds[0].label).toMatch(/^⋯ 6 events · /)
    expect(chips.map(c => c.label).slice(1)).toEqual(['A', 'B'])
  })

  it('tagPastTheEventCap', () => {
    const ex = shaped('cap', 10, 0)
    const capped = { ...ex, events: ex.events.slice(0, 10), timestamps: ex.timestamps.slice(0, 10) }
    const l = layoutSequences([capped], tc, none, { mode: 'both' })
    expect(l.rows[0].chips).toEqual(layoutSequences([capped], tc, none).rows[0].chips)
    expect(l.alignX).toBeNull()
  })

  it('edgeFoldsAreFocusableAndHitTested', () => {
    const l = layoutSequences([shaped('e', 10, 10)], tc, none, { mode: 'fold' })
    const fold = l.rows[0].chips[0].el
    const r = rectOf(l, fold)
    expect(hitTest(l, r.x + 1, r.y + 1)).toEqual(fold)
    expect(moveFocus(l, fold, 'ArrowRight')).toMatchObject({ kind: 'bar' })
    expect(moveFocus(l, fold, 'End')).toEqual({ kind: 'fold', row: 0, segment: -1, edge: 'suffix' })
  })

  it('barcodeMetrics', () => {
    const l = layoutSequences([shaped('e', 20, 0)], tc, none, { mode: 'both', metrics: BARCODE_METRICS })
    expect(l.rows[0].chips[0].w).toBe(13)
  })
})

describe('split occurrences, label tabs and pieces', () => {
  const tc = buildTagColors(['A', 'B', 'Cov', 'Fix'])
  const ts = (n: number) => Array.from({ length: n }, (_, i) => new Date(Date.UTC(2026, 0, 1, 0, 0, i)).toISOString())
  /** p A B | q A B | r: occurrence 0 at 1–3, occurrence 1 at 4–6; three pieces. */
  function splitShape(id = 's', piecesCut = 0): SolSequenceExample {
    const events = ['p', 'A', 'B', 'q', 'A', 'B', 'r']
    return withWholePiece({
      ...example(id), events, timestamps: ts(events.length),
      segments: [seg('prefix', null, null, 0, 1), seg('tag', 'A', 0, 1, 2), seg('tag', 'B', 1, 2, 3), seg('suffix', null, null, 3, 7)],
      occurrences: [
        { occurrence: 1, kind: 'tag', label: 'A', element: 0, from: 4, to: 5 },
        { occurrence: 1, kind: 'tag', label: 'B', element: 1, from: 5, to: 6 },
      ],
      fields: { split_count: 2, score: 3 },
      pieces: [
        { from: 0, to: 3, fields: { split_index: 0, split_count: 2 } },
        { from: 3, to: 6, fields: { split_index: 1, split_count: 2 } },
        { from: 6, to: 7, fields: { split_index: 2, split_count: 2 } },
      ],
      piecesCut,
    })
  }

  it('laysLaterOccurrencesAsBarsOfTheirElement', () => {
    const row = layoutSequences([splitShape()], tc, none).rows[0]
    const a1 = row.bars.find(b => b.el.kind === 'bar' && b.el.occurrence === 1 && b.label === 'A')!
    const b1 = row.bars.find(b => b.el.kind === 'bar' && b.el.occurrence === 1 && b.label === 'B')!
    expect(a1).toMatchObject({ x: HEADER_W + 4 * STEP, w: CHIP_W, colour: tc.A })
    expect(b1).toMatchObject({ x: HEADER_W + 5 * STEP, w: CHIP_W })
    expect(a1.el).toEqual({ kind: 'bar', row: 0, segment: 1, occurrence: 1 })
    expect(b1.el).toEqual({ kind: 'bar', row: 0, segment: 2, occurrence: 1 })
    expect(row.chips[4].el).toEqual({ kind: 'chip', row: 0, segment: 1, index: 4, occurrence: 1 })
    expect(row.chips[4].colour).toBe(tc.A)
    // the suffix is split around them
    expect(row.bars.map(b => elementKey(b.el))).toEqual(['bar:0:0', 'bar:0:1', 'bar:0:2', 'bar:0:3', 'bar:0:1:o1', 'bar:0:2:o1', 'bar:0:3:p6'])
    expect(row.bars.filter(b => b.label === 'suffix').map(b => [b.x, b.w])).toEqual([[HEADER_W + 3 * STEP, CHIP_W], [HEADER_W + 6 * STEP, CHIP_W]])
  })

  it('recordedViewLaysNoOccurrences', () => {
    const ex = { ...splitShape(), sources: [0, 1, 2, 3, 4, 5, 6], recorded: recordedOf(['p', 'A', 'B', 'q', 'A', 'B', 'r']) }
    const row = layoutSequences([ex], tc, none, { view: 'recorded', split: 'off' }).rows[0]
    expect(row.bars.some(b => b.el.kind === 'bar' && b.el.occurrence !== undefined)).toBe(false)
    expect(row.chips[4].el).toEqual({ kind: 'chip', row: 0, segment: 3, index: 4, recorded: 4 })
  })

  const tagged = (events: string[], segments: SolSegment[], occurrences: SolSequenceExample['occurrences']) =>
    withWholePiece({ ...example('t'), events, timestamps: ts(events.length), segments, occurrences })
  it.each([
    ['Cov Fix contiguous', tagged(['Cov', 'Fix'], [seg('tag', 'Cov', 0, 0, 1), seg('tag', 'Fix', 1, 1, 2)], []),
      [[true, false], [true, false]]],
    ['Cov Cov contiguous', tagged(['Cov', 'Cov'], [seg('tag', 'Cov', 0, 0, 1), seg('suffix', null, null, 1, 2)],
      [{ occurrence: 1, kind: 'tag', label: 'Cov', element: 0, from: 1, to: 2 }]),
      [[true, false], [false, true]]],
    ['Cov x Cov', tagged(['Cov', 'x', 'Cov'], [seg('tag', 'Cov', 0, 0, 1), seg('suffix', null, null, 1, 3)],
      [{ occurrence: 1, kind: 'tag', label: 'Cov', element: 0, from: 2, to: 3 }]),
      [[true, false], [true, false]]],
  ] as const)('tabRule %s', (_, ex, want) => {
    const bars = layoutSequences([ex], tc, none).rows[0].bars
    expect(bars.filter(b => b.tag).map(b => [b.tab, b.joinPrev])).toEqual(want)
    for (const b of bars.filter(x => !x.tag)) expect([b.tab, b.joinPrev]).toEqual([false, false])
  })

  it('dividersAtPieceStarts', () => {
    const row = layoutSequences([splitShape()], tc, none).rows[0]
    expect(row.piece).toBeNull()
    expect(row.dividers.map(d => d.x)).toEqual([row.chips[3].x, row.chips[6].x])
    expect(row.dividers.map(d => d.label)).toEqual(['1', '2'])
    expect(row.dividers[0].tip).toContain('split_index=1, split_count=2')
    expect(row.fields).toEqual({ split_count: 2, score: 3 })
  })

  it('dividersMoveWithAlignedRows', () => {
    const l = layoutSequences([splitShape('a'), { ...splitShape('b'), events: ['x', 'p', 'A', 'B', 'q', 'A', 'B', 'r'] }], tc, none, { mode: 'align' })
    // the first example has no extra lead; its row moves, and its dividers with it
    expect(l.rows[0].dividers[0].x).toBe(l.rows[0].chips[3].x)
  })

  it.each(['off', 'dividers', 'rows'] as SplitView[])('a single-piece example lays one row with no dividers (%s)', (split) => {
    const l = layoutSequences([example('1')], colors, none, { split })
    expect(l.rows).toHaveLength(1)
    expect(l.rows[0].dividers).toEqual([])
    expect(l.rows[0].piece).toBe(split === 'rows' ? 0 : null)
  })

  it('rowsModeLaysOnePieceRowEach', () => {
    const l = layoutSequences([splitShape()], tc, none, { split: 'rows' })
    expect(l.rows.map(r => [r.example, r.piece])).toEqual([[0, 0], [0, 1], [0, 2]])
    expect(l.rows.map(r => r.chips.map(c => c.label))).toEqual([['p', 'A', 'B'], ['q', 'A', 'B'], ['r']])
    expect(l.rows.map(r => r.y)).toEqual([0, ROW_H, 2 * ROW_H])
    expect(l.height).toBe(3 * ROW_H)
    expect(l.rows[1].chips[0]).toMatchObject({ x: HEADER_W, el: { kind: 'chip', row: 1, segment: 3, index: 3 } })
    expect(l.rows.every(r => r.dividers.length === 0)).toBe(true)
    expect(l.rows[1].fields).toEqual({ split_count: 2, score: 3, split_index: 1 })
    const keys = l.rows.flatMap((_, k) => elementOrder(l, k).map(elementKey))
    expect(new Set(keys).size).toBe(keys.length)
    expect(moveFocus(l, { kind: 'row', row: 0 }, 'ArrowDown')).toEqual({ kind: 'row', row: 1 })
    expect(moveFocus(l, { kind: 'chip', row: 0, segment: 1, index: 1 }, 'ArrowDown'))
      .toEqual({ kind: 'chip', row: 1, segment: 1, index: 4, occurrence: 1 })
    expect(firstRowOf(l, 0)).toBe(0)
    expect(firstRowOf(layoutSequences([splitShape('a'), splitShape('b')], tc, none, { split: 'rows' }), 1)).toBe(3)
  })

  it('rowsModeFoldsEachPiece', () => {
    const events = ['A', 'p0', 'p1', 'p2', 'p3', 'p4', 'p5', 'A']
    const ex = withWholePiece({
      ...example('f'), events, timestamps: ts(events.length),
      segments: [seg('tag', 'A', 0, 0, 1), seg('suffix', null, null, 1, 8)],
      occurrences: [{ occurrence: 1, kind: 'tag', label: 'A', element: 0, from: 7, to: 8 }],
      pieces: [{ from: 0, to: 1, fields: { split_index: 0 } }, { from: 1, to: 8, fields: { split_index: 1 } }],
    })
    const l = layoutSequences([ex], tc, none, { split: 'rows', mode: 'fold' })
    expect(l.rows[0].chips.map(c => c.label)).toEqual(['A'])
    expect(l.rows[1].chips.map(c => (c.el.kind === 'fold' ? 'fold' : c.label))).toEqual(['fold', 'A'])
    expect(l.rows[1].chips[0].label).toMatch(/^⋯ 6 events · /)
    // the run before the piece's first tag is suffix events: a suffix edge, opened with the suffix
    expect(l.rows[1].chips[0].el).toEqual({ kind: 'fold', row: 1, segment: -1, edge: 'suffix' })
    expect(l.rows[1].chips[0].ariaLabel).toBe('folded suffix, 6 events, entity f')
    const prefixOpen = layoutSequences([ex], tc, none, { split: 'rows', mode: 'fold', openEdges: new Set(['prefix'] as const) })
    expect(prefixOpen.rows[1].chips[0].el).toMatchObject({ kind: 'fold', edge: 'suffix' })
    const suffixOpen = layoutSequences([ex], tc, none, { split: 'rows', mode: 'fold', openEdges: new Set(['suffix'] as const) })
    expect(suffixOpen.rows[1].chips.map(c => c.label)).toEqual(['p0', 'p1', 'p2', 'p3', 'p4', 'p5', 'A'])
  })

  it('rowsModeDoesNotFoldAMixedLeadingRun', () => {
    // piece 1: a gap of element 1 (an occurrence) then the suffix, then tag A: neither a prefix nor a suffix edge
    const events = ['A', 'g0', 'g1', 'g2', 'g3', 's0', 'A']
    const ex = withWholePiece({
      ...example('m'), events, timestamps: ts(events.length),
      segments: [seg('tag', 'A', 0, 0, 1), seg('gap', null, 1, 1, 1), seg('suffix', null, null, 1, 7)],
      occurrences: [
        { occurrence: 1, kind: 'gap', label: null, element: 1, from: 1, to: 5 },
        { occurrence: 1, kind: 'tag', label: 'A', element: 0, from: 6, to: 7 },
      ],
      pieces: [{ from: 0, to: 1, fields: {} }, { from: 1, to: 7, fields: {} }],
    })
    const l = layoutSequences([ex], tc, none, { split: 'rows', mode: 'fold' })
    expect(l.rows[1].chips.some(c => c.el.kind === 'fold')).toBe(false)
  })

  it.each(['fold', 'both'] as const)('rowsModeLaysAnUnmatchedExampleInFull %s', (mode) => {
    const plain = withWholePiece({ ...example('u'), segments: [] as SolSegment[], matched: false })
    const rows = layoutSequences([plain], tc, none, { split: 'rows', mode }).rows
    expect(rows).toHaveLength(1)
    expect(rows[0].chips).toEqual(layoutSequences([plain], tc, none, { split: 'dividers', mode }).rows[0].chips)
    expect(rows[0].chips.map(c => c.label)).toEqual(plain.events)
  })

  it('laysALaterOccurrenceOfAnElementOccurrenceZeroSkipped', () => {
    // `A >> * >> C`: occurrence 0's gap took no events (no segment); occurrence 1's gap took `g`
    const events = ['A', 'C', 'A', 'g', 'C', 's']
    const ex = withWholePiece({
      ...example('z'), events, timestamps: ts(events.length),
      segments: [seg('tag', 'A', 0, 0, 1), seg('tag', 'C', 2, 1, 2), seg('suffix', null, null, 2, 6)],
      occurrences: [
        { occurrence: 1, kind: 'tag', label: 'A', element: 0, from: 2, to: 3 },
        { occurrence: 1, kind: 'gap', label: null, element: 1, from: 3, to: 4 },
        { occurrence: 1, kind: 'tag', label: 'C', element: 2, from: 4, to: 5 },
      ],
    })
    const row = layoutSequences([ex], tc, none).rows[0]
    // a segment index past occurrence 0's that resolves to the occurrence's element
    expect(row.chips[3].el).toEqual({ kind: 'chip', row: 0, segment: 3, index: 3, occurrence: 1 })
    expect(segmentAt(ex, 3)).toMatchObject({ kind: 'gap', label: null, element: 1, from: 3, to: 4 })
    expect(segmentAt(ex, 1)).toBe(ex.segments[1])
    expect(segmentAt(ex, 4)).toBeUndefined()
    const gap = row.bars.find(b => b.el.kind === 'bar' && b.el.segment === 3)!
    expect(gap).toMatchObject({ label: 'gap', x: row.chips[3].x, w: CHIP_W, tag: false })
    expect(elementKey(gap.el)).toBe('bar:0:3:o1')
    expect(gap.ariaLabel).toBe('gap, 1 event, occurrence 2')
    expect(row.bars.filter(b => b.label === 'suffix').map(b => b.x)).toEqual([row.chips[5].x])
    // folding element 1 folds it too
    const folded = layoutSequences([ex], tc, new Set([1])).rows[0].chips
    expect(folded[3].el).toEqual({ kind: 'fold', row: 0, segment: 3 })
  })

  it.each(['fold', 'both'] as const)('rowsModeFoldsATaglessPieceAsASuffix %s', (mode) => {
    const events = ['A', 's0', 's1', 's2', 's3', 's4']
    const ex = withWholePiece({
      ...example('t'), events, timestamps: ts(events.length),
      segments: [seg('tag', 'A', 0, 0, 1), seg('suffix', null, null, 1, 6)],
      pieces: [{ from: 0, to: 1, fields: {} }, { from: 1, to: 6, fields: {} }],
    })
    const rows = layoutSequences([ex], tc, none, { split: 'rows', mode }).rows
    expect(rows[1].chips).toHaveLength(1)
    expect(rows[1].chips[0].el).toEqual({ kind: 'fold', row: 1, segment: -1, edge: 'suffix' })
    expect(rows[1].chips[0].label).toMatch(/^⋯ 5 events · /)
    // as dividers mode folds the same events
    const one = layoutSequences([ex], tc, none, { mode }).rows[0]
    expect(one.chips.at(-1)!.label).toBe(rows[1].chips[0].label)
    // an open suffix shows them; an unsplit tagless row still never folds
    expect(layoutSequences([ex], tc, none, { split: 'rows', mode, openEdges: new Set(['suffix'] as const) }).rows[1].chips)
      .toHaveLength(5)
  })

  describe('steps of a split sequence', () => {
    /** A B | q | A B | r: occurrence 0 at 0–2, occurrence 1 at 3–5. `noise`: where a removed record sits in the recorded events. */
    const split = (noise?: number, occurrences = true): SolSequenceExample => {
      const events = ['A', 'B', 'q', 'A', 'B', 'r']
      const names = noise === undefined ? events : [...events.slice(0, noise), 'noise', ...events.slice(noise)]
      return withWholePiece({
        ...example('s'), events, timestamps: ts(events.length),
        segments: [seg('tag', 'A', 0, 0, 1), seg('tag', 'B', 1, 1, 2), seg('suffix', null, null, 2, 6)],
        occurrences: occurrences ? [
          { occurrence: 1, kind: 'tag', label: 'A', element: 0, from: 3, to: 4 },
          { occurrence: 1, kind: 'tag', label: 'B', element: 1, from: 4, to: 5 },
        ] : [],
        recorded: recordedOf(names), sources: events.map((_, i) => (noise !== undefined && i >= noise ? i + 1 : i)),
        recordedKept: names.map(e => e !== 'noise'),
      })
    }
    const row = (ex: SolSequenceExample, opts: Parameters<typeof layoutSequences>[3] = {}) =>
      layoutSequences([ex], tc, none, { split: 'off', view: 'recorded', ...opts }).rows[0]

    it('recordedChipsHaveTheReplayedSteps', () => {
      const steps = [0, 1, null, 0, 1, 'suffix']
      expect(row(split(), { view: 'replayed' }).chips.map(c => c.step)).toEqual(steps)
      expect(row(split()).chips.map(c => c.step)).toEqual(steps)
      // a removed record has no step
      expect(row(split(4)).chips.map(c => [c.label, c.step])).toEqual(
        [['A', 0], ['B', 1], ['q', null], ['A', 0], ['noise', null], ['B', 1], ['r', 'suffix']])
    })

    it.each([
      ['spans the later match', undefined, [0, 1, null]],
      ['starts after the last match', 5, [0, 1, null, 'suffix']],
    ] as const)('a recorded bar has a step only when all its events share it: the last bar %s', (_, noise, steps) => {
      expect(row(split(noise)).bars.map(b => b.step)).toEqual(steps)
    })

    it.each([[true, null], [false, 'suffix']] as const)('a recorded fold has a step only when all its events share it (split %s)', (occurrences, step) => {
      const fold = row(split(undefined, occurrences), { mode: 'fold' }).chips.at(-1)!
      expect(fold.el).toMatchObject({ kind: 'fold', edge: 'suffix' })
      expect(fold.step).toBe(step)
    })
  })

  it('recordedViewWithRowsFallsBackToOff', () => {
    const ex = { ...splitShape(), sources: [0, 1, 2, 3, 4, 5, 6], recorded: recordedOf(['p', 'A', 'B', 'q', 'A', 'B', 'r']) }
    const l = layoutSequences([ex, splitShape('b')], tc, none, { view: 'recorded', split: 'rows' })
    expect(l.rows.map(r => [r.example, r.piece])).toEqual([[0, null], [1, null]])
    expect(l.rows.every(r => r.dividers.length === 0)).toBe(true)
    expect(l.rows[0].bars.some(b => b.el.kind === 'bar' && b.el.occurrence !== undefined)).toBe(false)
    expect(l.rows[0].chips.some(c => c.el.kind === 'chip' && c.el.occurrence !== undefined)).toBe(false)
  })

  it('offIgnoresPieces', () => {
    const l = layoutSequences([splitShape()], tc, none, { split: 'off' })
    expect(l.rows).toHaveLength(1)
    expect(l.rows[0].dividers).toEqual([])
    expect(l.rows[0].piece).toBeNull()
  })

  it.each([
    // Dividers: split_count is always a shown column, never in `+N`.
    ['dividers', ['split_count', 'a', 'b', 'c'], ['d', 'e']],
    ['rows', ['split_index', 'split_count', 'a', 'b'], ['c', 'd', 'e']],
  ] as const)('fieldColumnsCapAtFour %s', (split, shown, more) => {
    const ex = { ...splitShape(), fields: { e: 1, d: 'x', c: true, b: null, a: 2, split_count: 2 } }
    expect(fieldColumns([ex, example('2')], split)).toEqual({ shown, more })
  })

  it('fieldColumnsSkipEntityIdAndHashFields', () => {
    const ex = { ...example('1'), fields: { entity_id: 'x', n: 1, '#spans': 2 } }
    expect(fieldColumns([ex], 'dividers')).toEqual({ shown: ['n'], more: [] })
  })

  it('fieldColumnsWidenTheRowHeader', () => {
    const l = layoutSequences([example('1')], colors, none, { fields: ['a', 'b'] })
    expect(rowHeaderW(l)).toBe(HEADER_W + 2 * CHIP_METRICS.fieldW)
    expect(CHIP_METRICS.fieldW).toBe(72)
    expect(BARCODE_METRICS.fieldW).toBe(72)
    expect(l.rows[0].chips[0].x).toBe(rowHeaderW(l))
    expect(l.width).toBe(rowHeaderW(l) + 6 * STEP)
    expect(hitTest(l, HEADER_W + 10, BAR_H)).toEqual({ kind: 'row', row: 0 })
    expect(rectOf(l, { kind: 'row', row: 0 }).w).toBe(rowHeaderW(l))
  })

  it.each(['dividers', 'rows'] as SplitView[])('moreMarksTheLastPieceRow %s', (split) => {
    const l = layoutSequences([splitShape('a', 2), splitShape('b')], tc, none, { split })
    const more = l.rows.map(r => r.more)
    expect(more).toEqual(split === 'rows' ? [0, 0, 2, 0, 0, 0] : [2, 0])
  })

  it('remapRowFollowsTheExampleAndPiece', () => {
    const rows = layoutSequences([splitShape('a'), splitShape('b')], tc, none, { split: 'rows' }).rows
    const one = layoutSequences([splitShape('a'), splitShape('b')], tc, none).rows
    expect(remapRow(rows, one, 4)).toBe(1)
    expect(remapRow(one, rows, 1)).toBe(3)
    expect(remapRow(one, [one[1]], 0)).toBeNull()
  })
})
