import { describe, expect, it } from 'vitest'
import { applyEditorSearch, parseEditorSearch, type EditorUrlState } from './editorUrlState'

const DEFAULTS: EditorUrlState = { speed: 1, unmatched: false, tab: 'examples', pages: 1, layout: 'both', chart: 'tree', marks: 'markers', split: 'dividers', pins: [], colour: 'tags' }

describe('editorUrlState', () => {
  it('round-trips every key, including multi-line SOL with >>, quotes and unicode', () => {
    const s: EditorUrlState = {
      sol: "a >> b\n  where x = 'é ✓' // note\n>> c{2,3}",
      speed: 2.5, unmatched: true, tab: 'paths', example: 'order-17', pages: 4, layout: 'align', chart: 'radial', marks: 'bars', split: 'rows',
      sample: 77, pins: ['o-1', 'a&b'], colour: 'events',
    }
    const { search, solOmitted } = applyEditorSearch('', s)
    expect(solOmitted).toBe(false)
    expect(parseEditorSearch(search)).toEqual(s)
  })

  it('writes nothing for the defaults', () => {
    expect(applyEditorSearch('', DEFAULTS)).toEqual({ search: '', solOmitted: false })
    expect(parseEditorSearch('')).toEqual(DEFAULTS)
  })

  it.each([
    ['?pages=50', 50], ['?pages=20', 20], ['?pages=7', 7], ['?pages=0', 1], ['?pages=-3', 1], ['?pages=x', 1],
  ])('parses %s as pages=%d', (search, pages) => {
    expect(parseEditorSearch(search).pages).toBe(pages)
  })

  it('a write of another key keeps pages above the restore cap', () => {
    const { search } = applyEditorSearch('?pages=30', { ...parseEditorSearch('?pages=30'), tab: 'barcode' })
    expect(new URLSearchParams(search).get('pages')).toBe('30')
  })

  it.each([['?speed=0'], ['?speed=-1'], ['?speed=abc'], ['?tab=nope']])('ignores a bad value in %s', (search) => {
    expect(parseEditorSearch(search)).toEqual(DEFAULTS)
  })

  it('leaves sol out and reports it when the link would exceed 6000 characters', () => {
    const { search, solOmitted } = applyEditorSearch('?sol=old', { ...DEFAULTS, sol: 'a >> b '.repeat(1000), pages: 3 })
    expect(solOmitted).toBe(true)
    expect(new URLSearchParams(search).has('sol')).toBe(false)
    expect(search).toBe('?pages=3')
  })

  it('keeps unknown params and removes keys that return to their default', () => {
    const first = applyEditorSearch('?entityType=order&from=2025-01-01', { ...DEFAULTS, tab: 'barcode' }).search
    expect(new URLSearchParams(first).get('entityType')).toBe('order')
    expect(new URLSearchParams(first).get('from')).toBe('2025-01-01')
    expect(new URLSearchParams(first).get('tab')).toBe('barcode')
    const second = applyEditorSearch(first, DEFAULTS).search
    expect(second).toBe('?entityType=order&from=2025-01-01')
  })

  it.each([['full'], ['fold'], ['align'], ['both']] as const)('round-trips layout=%s', (layout) => {
    const { search } = applyEditorSearch('', { ...DEFAULTS, layout })
    expect(new URLSearchParams(search).get('layout')).toBe(layout === 'both' ? null : layout)
    expect(parseEditorSearch(search).layout).toBe(layout)
  })

  it('reads an unknown layout as both', () => {
    expect(parseEditorSearch('?layout=zzz').layout).toBe('both')
  })

  it('reads an old tab=sunburst link as paths and writes tab=paths', () => {
    const s = parseEditorSearch('?tab=sunburst&speed=2')
    expect(s.tab).toBe('paths')
    expect(new URLSearchParams(applyEditorSearch('?tab=sunburst&speed=2', s).search).get('tab')).toBe('paths')
  })

  it.each([['?chart=radial', 'radial'], ['?chart=tree', 'tree'], ['?chart=zzz', 'tree'], ['', 'tree']] as const)(
    'parses %s as chart=%s', (search, chart) => {
      expect(parseEditorSearch(search).chart).toBe(chart)
    })

  it('writes chart only when it is radial', () => {
    expect(new URLSearchParams(applyEditorSearch('', { ...DEFAULTS, chart: 'radial' }).search).get('chart')).toBe('radial')
    expect(new URLSearchParams(applyEditorSearch('?chart=radial', DEFAULTS).search).has('chart')).toBe(false)
  })

  it.each([['?marks=bars', 'bars'], ['?marks=markers', 'markers'], ['?marks=zzz', 'markers'], ['', 'markers']] as const)(
    'parses %s as marks=%s', (search, marks) => {
      expect(parseEditorSearch(search).marks).toBe(marks)
    })

  it.each([['?split=off', 'off'], ['?split=rows', 'rows'], ['?split=dividers', 'dividers'], ['?split=zzz', 'dividers'], ['', 'dividers']] as const)(
    'parses %s as split=%s', (search, split) => {
      expect(parseEditorSearch(search).split).toBe(split)
    })

  it('writes marks only when bars and split only when off or rows', () => {
    expect(new URLSearchParams(applyEditorSearch('', { ...DEFAULTS, marks: 'bars' }).search).get('marks')).toBe('bars')
    expect(new URLSearchParams(applyEditorSearch('?marks=bars', DEFAULTS).search).has('marks')).toBe(false)
    expect(new URLSearchParams(applyEditorSearch('', { ...DEFAULTS, split: 'off' }).search).get('split')).toBe('off')
    expect(new URLSearchParams(applyEditorSearch('', { ...DEFAULTS, split: 'rows' }).search).get('split')).toBe('rows')
    expect(new URLSearchParams(applyEditorSearch('?split=rows', DEFAULTS).search).has('split')).toBe(false)
  })

  it('round-trips the Table tab with its group and measure, and keeps other params', () => {
    const { search } = applyEditorSearch('?entityType=order', { ...DEFAULTS, tab: 'table', group: 'plan', measure: 'amount' })
    expect(search).toBe('?entityType=order&tab=table&group=plan&measure=amount')
    expect(parseEditorSearch(search)).toEqual({ ...DEFAULTS, tab: 'table', group: 'plan', measure: 'amount' })
    expect(applyEditorSearch(search, DEFAULTS).search).toBe('?entityType=order')
  })

  it('round-trips the Matched group, whose name starts with #', () => {
    const { search } = applyEditorSearch('', { ...DEFAULTS, tab: 'table', group: '#matched' })
    expect(search).toBe('?tab=table&group=%23matched')
    expect(parseEditorSearch(search).group).toBe('#matched')
  })

  it('reads an empty group or measure as absent', () => {
    expect(parseEditorSearch('?group=&measure=')).toEqual(DEFAULTS)
  })

  it('still parses /streams/new?entityType=x as defaults', () => {
    expect(parseEditorSearch('?entityType=x')).toEqual(DEFAULTS)
  })
})
