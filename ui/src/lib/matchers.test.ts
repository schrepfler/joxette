import { describe, expect, it } from 'vitest'
import { matcherLabel } from './matchers'
import type { MatcherConfig } from '../api/client'

const list: MatcherConfig[] = [
  { id: 1, ordinal: 0, messageType: 'marketSet', idSource: 'value', idExpression: '$.marketSet.fixtureId' },
  { id: 2, ordinal: 1, messageType: null, idSource: 'value', idExpression: '$.fixture.id' },
  { id: 3, ordinal: 2, idSource: 'header', idExpression: 'fixture-id' },
]

describe('matcherLabel', () => {
  it('shows the name, or #<position> for an unnamed matcher', () => {
    expect(matcherLabel(list[0])).toBe('marketSet')
    expect(matcherLabel(list[1])).toBe('#2')
    expect(matcherLabel(list[2])).toBe('#3')
  })
})
