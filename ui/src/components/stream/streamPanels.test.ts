import { describe, expect, it } from 'vitest'
import { addPanel, movePanel, removePanel } from './streamPanels'
import { emptyStreamState, MAX_PANELS } from './streamUrlState'

const p = (n: string) => ({ ...emptyStreamState(), pinned: [n] })

describe('streamPanels', () => {
  it('adds up to the cap', () => {
    expect(addPanel([p('a')], p('b'))?.map(x => x.pinned[0])).toEqual(['a', 'b'])
    expect(addPanel(Array.from({ length: MAX_PANELS }, (_, i) => p(String(i))), p('x'))).toBeNull()
  })
  it('removes, keeping at least one panel', () => {
    expect(removePanel([p('a'), p('b')], 0).map(x => x.pinned[0])).toEqual(['b'])
    expect(removePanel([p('a')], 0)).toEqual([emptyStreamState()])
  })
  it.each([[0, 1, ['b', 'a', 'c']], [2, -1, ['a', 'c', 'b']], [0, -1, ['a', 'b', 'c']], [2, 1, ['a', 'b', 'c']]] as const)(
    'moves panel %i by %i', (i, dir, expected) => {
      expect(movePanel([p('a'), p('b'), p('c')], i, dir).map(x => x.pinned[0])).toEqual(expected)
    })
})
