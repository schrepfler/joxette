import { describe, expect, it } from 'vitest'
import type { FilterChip } from '../../api/streamTimeline'
import {
  ARRAY_LIMIT, chipActive, foldablePaths, chipForHeader, jsonLines, microTime, pathId, previewValue, toggleValueChip,
} from './streamJsonLines'

const render = (v: unknown, expanded?: Set<string>, collapsed?: Set<string>) =>
  jsonLines(v, expanded, collapsed).map(l => ' '.repeat(l.indent) + (l.key !== undefined ? `${JSON.stringify(l.key)}: ` : '') + l.text + l.suffix)

describe('jsonLines', () => {
  it('collapses an object or array to one line with its size, keeping the comma', () => {
    const v = { a: { x: 1, y: 2 }, b: [1, 2, 3], c: 4 }
    expect(render(v, undefined, new Set([pathId(['a']), pathId(['b'])]))).toEqual([
      '{', '  "a": {…}  2 keys,', '  "b": […]  3 items,', '  "c": 4', '}',
    ])
  })

  it.each([
    [['a'], { id: pathId(['a']), size: 2, collapsed: false }],
    [['b'], { id: pathId(['b']), size: 1, collapsed: false }],
  ])('offers a fold toggle on the opening line of %j', (path, fold) => {
    const lines = jsonLines({ a: { x: 1, y: 2 }, b: [{ z: 1 }] })
    expect(lines.find(l => l.text !== '}' && l.text !== ']' && JSON.stringify(l.path) === JSON.stringify(path) && l.kind === 'p')?.fold).toEqual(fold)
  })

  it('never folds the root or an empty node', () => {
    const lines = jsonLines({ a: {}, b: [] })
    expect(lines.filter(l => l.fold)).toEqual([])
  })

  it('lists every foldable path, for collapse all', () => {
    expect(foldablePaths({ a: { x: [1] }, b: [], c: [{ d: 1 }] })).toEqual(
      [pathId(['a']), pathId(['a', 'x']), pathId(['c']), pathId(['c', 0])])
  })

  it('gives the lines of JSON.stringify(v, null, 2) for nested objects and arrays', () => {
    const v = { a: 1, b: { c: 'x', d: [true, null, { e: 2.5 }] }, f: [], g: {} }
    expect(render(v).join('\n')).toBe(JSON.stringify(v, null, 2))
  })

  it('marks token kinds and paths, keeping object keys as strings and indices as numbers', () => {
    const lines = jsonLines({ items: [{ sku: 'A' }], ok: false, n: 3 })
    const sku = lines.find(l => l.key === 'sku')!
    expect(sku).toMatchObject({ kind: 's', text: '"A"', path: ['items', 0, 'sku'], jsonPath: '$.items[0].sku', clickable: true })
    expect(sku.chip).toEqual({ mode: 'dim', key: 'json:$.items[0].sku', value: 'A' })
    expect(lines.find(l => l.key === 'ok')).toMatchObject({ kind: 'b', text: 'false', chip: { value: 'false' } })
    expect(lines.find(l => l.key === 'n')).toMatchObject({ kind: 'n', text: '3' })
    expect(lines[0]).toMatchObject({ kind: 'p', text: '{', clickable: false })
  })

  it.each([
    ['an odd key', { 'a.b': 1 }, 'a.b'],
    ['a key with a space', { 'two words': 'x' }, 'two words'],
    ['an empty string', { s: '' }, 's'],
  ])('does not make %s clickable', (_name, v, key) => {
    const line = jsonLines(v).find(l => l.key === key)!
    expect(line.clickable).toBe(false)
    expect(line.chip).toBeUndefined()
  })

  it('makes null a (none) chip', () => {
    expect(jsonLines({ x: null }).find(l => l.key === 'x')!.chip).toEqual({ mode: 'dim', key: 'json:$.x', value: '(none)' })
  })

  it('keeps a numeric object key a string, never an index', () => {
    const line = jsonLines({ '3': 'x' }).find(l => l.key === '3')!
    expect(line.path).toEqual(['3'])
    expect(line.jsonPath).toBeNull()
    expect(line.clickable).toBe(false)
    const item = jsonLines(['x']).find(l => l.text === '"x"')!
    expect(item.path).toEqual([0])
    expect(item).toMatchObject({ jsonPath: '$[0]', clickable: true })
    expect(jsonLines('top').at(0)).toMatchObject({ path: [], jsonPath: null, clickable: false })   // '$' alone is not a dimension
  })

  it('folds arrays longer than the limit and expands them per path', () => {
    const v = { xs: Array.from({ length: ARRAY_LIMIT + 7 }, (_, i) => i), ys: Array.from({ length: ARRAY_LIMIT + 1 }, (_, i) => i) }
    const folded = jsonLines(v)
    const more = folded.filter(l => l.more)
    expect(more.map(l => l.text)).toEqual(['+7 more', '+1 more'])
    expect(more[0].more).toEqual({ id: pathId(['xs']), hidden: 7, expanded: false })
    expect(folded.filter(l => l.kind === 'n')).toHaveLength(2 * ARRAY_LIMIT)
    expect(folded.find(l => l.path[0] === 'xs' && l.path[1] === ARRAY_LIMIT - 1)!.suffix).toBe(',')

    const open = jsonLines(v, new Set([pathId(['xs'])]))
    expect(open.filter(l => l.kind === 'n' && l.path[0] === 'xs')).toHaveLength(ARRAY_LIMIT + 7)
    expect(open.filter(l => l.more).map(l => l.text)).toEqual(['show fewer', '+1 more'])
    expect(open.find(l => l.path[0] === 'xs' && l.path[1] === ARRAY_LIMIT + 6)!.suffix).toBe('')
  })

  it('does not fold an array of exactly the limit', () => {
    expect(jsonLines(Array.from({ length: ARRAY_LIMIT }, () => 1)).some(l => l.more)).toBe(false)
  })
})

describe('previewValue', () => {
  it('parses JSON, raw or base64', () => {
    expect(previewValue('{"a":1}')).toMatchObject({ kind: 'json', value: { a: 1 } })
    expect(previewValue(btoa('{"a":1}'))).toMatchObject({ kind: 'json', value: { a: 1 } })
  })

  it('keeps plain text and binary as one text block', () => {
    expect(previewValue('hello world')).toEqual({ kind: 'text', text: 'hello world' })
    expect(previewValue('AAEC/w==')).toEqual({ kind: 'text', text: 'AAEC/w==' })
    expect(previewValue(null)).toBeNull()
  })
})

describe('chips', () => {
  const dim: FilterChip = { mode: 'dim', key: 'json:$.status', value: 'PAID' }

  it('is active for a dim or hide chip with the same key and value', () => {
    expect(chipActive([dim], dim)).toBe(true)
    expect(chipActive([{ ...dim, mode: 'hide' }], dim)).toBe(true)
    expect(chipActive([{ ...dim, value: 'NEW' }], dim)).toBe(false)
  })

  it('toggles: adds a dim chip, then removes the matching one', () => {
    const other: FilterChip = { mode: 'hide', key: 'topic', value: 'x' }
    const added = toggleValueChip([other], dim)
    expect(added).toEqual([other, dim])
    expect(toggleValueChip(added, dim)).toEqual([other])
    expect(toggleValueChip([{ ...dim, mode: 'hide' }], dim)).toEqual([])
  })

  it('makes header chips only for allowlisted keys and non-empty values', () => {
    expect(chipForHeader('trace-id', 'abc')).toEqual({ mode: 'dim', key: 'header:trace-id', value: 'abc' })
    expect(chipForHeader('bad key', 'abc')).toBeNull()
    expect(chipForHeader('k', '')).toBeNull()
    expect(chipForHeader('x'.repeat(129), 'v')).toBeNull()
  })
})

describe('microTime', () => {
  it('keeps the microseconds of the ISO string', () => {
    expect(microTime('2026-12-06T10:00:00.123456Z')).toMatch(/:00\.123456$/)
    expect(microTime('2026-12-06T10:00:00.5Z')).toMatch(/:00\.500000$/)
    expect(microTime('2026-12-06T10:00:00Z')).toMatch(/:00\.000000$/)
    expect(microTime('nope')).toBe('nope')
  })
})
