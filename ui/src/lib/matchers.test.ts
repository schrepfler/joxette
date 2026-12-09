import { describe, expect, it } from 'vitest'
import { fromEntries, matcherLabel, moveMatcher, toEntry } from './matchers'
import type { MatcherConfig } from '../api/client'

const list: MatcherConfig[] = [
  { id: 1, ordinal: 0, messageType: 'marketSet', idSource: 'value', idExpression: '$.marketSet.fixtureId' },
  { id: 2, ordinal: 1, messageType: null, idSource: 'value', idExpression: '$.fixture.id' },
  { id: 3, ordinal: 2, idSource: 'header', idExpression: 'fixture-id' },
]

describe('moveMatcher', () => {
  it('moves a matcher down and returns PUT entries that keep ids', () => {
    expect(moveMatcher(list, 0, 1)?.map(e => e.id)).toEqual([2, 1, 3])
  })
  it('moves a matcher up', () => {
    expect(moveMatcher(list, 2, -1)?.map(e => e.id)).toEqual([1, 3, 2])
  })
  it('returns null at the ends', () => {
    expect(moveMatcher(list, 0, -1)).toBeNull()
    expect(moveMatcher(list, 2, 1)).toBeNull()
  })
})

describe('toEntry / matcherLabel', () => {
  it('drops the ordinal and keeps a missing name null', () => {
    expect(toEntry(list[2])).toEqual({ id: 3, messageType: null, idSource: 'header', idExpression: 'fixture-id' })
  })
  it('shows the name, or #<position> for an unnamed matcher', () => {
    expect(matcherLabel(list[0])).toBe('marketSet')
    expect(matcherLabel(list[1])).toBe('#2')
    expect(matcherLabel(list[2])).toBe('#3')
  })
})

describe('fromEntries', () => {
  it('renumbers ordinals in list order, so an unnamed matcher is labelled by its new position', () => {
    const moved = fromEntries(moveMatcher(list, 1, -1)!)
    expect(moved.map(m => [m.id, m.ordinal])).toEqual([[2, 0], [1, 1], [3, 2]])
    expect(matcherLabel(moved[0])).toBe('#1')
  })
})
