import { describe, expect, it } from 'vitest'
import { SOL_NEUTRAL, SOL_TAG_PALETTE, buildTagColors, extractPatternTags, resolveTagOrder, washOn } from './sol-colors'

describe('extractPatternTags', () => {
  it('extracts bare event names in pattern order', () => {
    expect(extractPatternTags('match home_page >> * >> search_page >> * >> watch_start'))
      .toEqual(['home_page', 'search_page', 'watch_start'])
  })

  it('uses the tag name for tagged elements', () => {
    expect(extractPatternTags('match A(event_a) >> * >> B(event_b)'))
      .toEqual(['A', 'B'])
  })

  it('skips wildcards, untagged alternations, and start/end anchors', () => {
    expect(extractPatternTags('match start >> (a | b) >> * >> end')).toEqual([])
  })

  it('reads quoted names without their quotes, in every line of the pattern', () => {
    expect(extractPatternTags("match 'orders.events'\n  >> A('a >> b') >> 'it''s'\nfilter 'x' in SEQ.name"))
      .toEqual(['orders.events', 'A', "it's"])
  })

  it('stops at the condition', () => {
    expect(extractPatternTags('match home >> tail\nif duration(home, tail) < 5min'))
      .toEqual(['home', 'tail'])
  })

  it('returns empty for queries without a match clause', () => {
    expect(extractPatternTags('filter MATCHED')).toEqual([])
  })

  it('deduplicates repeated names', () => {
    expect(extractPatternTags('match a >> b >> a')).toEqual(['a', 'b'])
  })

  it('gives the tags of a later match a place after the first one\'s', () => {
    expect(extractPatternTags('match split A(x)\nmatch B(y) >> C(z)')).toEqual(['A', 'B', 'C'])
  })
})

describe('buildTagColors', () => {
  it('assigns palette colours in order and neutral to implicit tags', () => {
    const colors = buildTagColors(['home_page', 'search_page'])
    expect(colors['home_page']).toBe(SOL_TAG_PALETTE[0])
    expect(colors['search_page']).toBe(SOL_TAG_PALETTE[1])
    expect(colors['PREFIX']).toBe(SOL_NEUTRAL)
    expect(colors['SUFFIX']).toBe(SOL_NEUTRAL)
  })

  it('does not burn palette slots on implicit tags', () => {
    const colors = buildTagColors(['PREFIX', 'home_page'])
    expect(colors['PREFIX']).toBe(SOL_NEUTRAL)
    expect(colors['home_page']).toBe(SOL_TAG_PALETTE[0])
  })

  it('wraps the palette when there are many tags', () => {
    const tags = Array.from({ length: SOL_TAG_PALETTE.length + 1 }, (_, i) => `t${i}`)
    const colors = buildTagColors(tags)
    expect(colors[`t${SOL_TAG_PALETTE.length}`]).toBe(SOL_TAG_PALETTE[0])
  })
})

describe('resolveTagOrder', () => {
  it('uses the authoritative result tag names when a result exists', () => {
    expect(resolveTagOrder('match C(event_c) >> * >> D(event_d)', ['A', 'B']))
      .toEqual(['A', 'B'])
  })

  it('falls back to parsing the live query text when there is no result yet', () => {
    expect(resolveTagOrder('match A(event_a) >> * >> B(event_b)', undefined))
      .toEqual(['A', 'B'])
  })

  it('falls back to parsing the query when the result has no user tags', () => {
    expect(resolveTagOrder('match A(event_a) >> * >> B(event_b)', []))
      .toEqual(['A', 'B'])
  })

  it('keeps the result order even after the query text is edited without re-running', () => {
    // Simulates: ran with A/B, then the user renamed B to C in the box but hasn't re-run yet.
    // The displayed result still has A/B spans, so colors must stay pinned to A/B.
    expect(resolveTagOrder('match A(event_a) >> * >> C(event_c)', ['A', 'B']))
      .toEqual(['A', 'B'])
  })
})

describe('dark theme', () => {
  const luminance = (rgb: number[]) => {
    const [r, g, b] = rgb.map((c) => { const v = c / 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4 })
    return 0.2126 * r + 0.7152 * g + 0.0722 * b
  }
  const contrast = (a: number[], b: number[]) => {
    const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x)
    return (hi + 0.05) / (lo + 0.05)
  }
  const parse = (css: string) => css.match(/\d+/g)!.map(Number)

  it.each([...SOL_TAG_PALETTE, SOL_NEUTRAL])('text reads on the dark wash of $strong, and the light one is unchanged', (c) => {
    // --ink-primary and --ink-secondary of the dark theme
    expect(contrast(parse(washOn(c, true)), [249, 250, 251])).toBeGreaterThan(7)
    expect(contrast(parse(washOn(c, true)), [209, 213, 219])).toBeGreaterThan(4.5)
    expect(washOn(c, false)).toBe(c.wash)
  })
})
