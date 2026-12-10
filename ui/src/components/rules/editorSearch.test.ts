import { describe, expect, it } from 'vitest'
import { applyEditorSearch, parseEditorSearch, selectedKeyOf } from './editorSearch'

describe('editor URL state', () => {
  it.each([
    ['', { view: 'hits', data: 'latest', sel: null, show: 'all' }],
    ['?view=entity&data=window&sel=0:12@1700000000000&show=misses', { view: 'entity', data: 'window', sel: '0:12@1700000000000', show: 'misses' }],
    ['?view=bogus&data=bogus&show=bogus&sel=x', { view: 'hits', data: 'latest', sel: null, show: 'all' }],
  ] as const)('parses %s', (search, state) => {
    expect(parseEditorSearch(search)).toEqual(state)
  })

  it('writes only its own keys, keeping from/to and dropping defaults', () => {
    expect(applyEditorSearch('?from=a&to=b&view=entity', { view: 'hits', show: 'conflicts' })).toBe('?from=a&to=b&show=conflicts')
    expect(applyEditorSearch('?data=window', { data: 'latest' })).toBe('')
  })

  it('keeps the window segments byte-for-byte and writes the selection readably', () => {
    const search = '?from=2026-12-10T10:00:00.000Z&to=2026-12-10T11:00:00.000Z'
    expect(applyEditorSearch(search, { data: 'window', sel: '0:12@1700000000000' }))
      .toBe(`${search}&data=window&sel=0:12@1700000000000`)
  })

  it('the selection key is partition:offset', () => {
    expect(selectedKeyOf('0:12@1700000000000')).toBe('0:12')
    expect(selectedKeyOf(null)).toBeNull()
  })
})
