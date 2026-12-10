import { describe, expect, it } from 'vitest'
import { entityMatcherKind, issuesFor, matcherFieldPath } from './ruleKinds'
import type { DraftRule } from './ruleDraft'

const kind = entityMatcherKind('fixture')
const rule = (key: string, source: DraftRule['source'], expression: string | null, name: string | null = null, id?: number): DraftRule =>
  ({ key, id, name, source, expression, origin: id == null ? 'added' : 'stored' })

describe('entityMatcherKind', () => {
  it('maps stored matchers to draft rules with stable keys', () => {
    expect(kind.fromStored([{ id: 7, ordinal: 0, messageType: 'marketSet', idSource: 'value', idExpression: '$.a' }]))
      .toEqual([{ key: 'id:7', id: 7, name: 'marketSet', source: 'value', expression: '$.a', origin: 'stored' }])
  })

  it('sends ids for stored rules and omits an empty name', () => {
    expect(kind.toEntries([rule('id:7', 'value', '$.a', 'marketSet', 7), rule('n', 'header', 'x-id', '  ')]))
      .toEqual([{ id: 7, messageType: 'marketSet', idSource: 'value', idExpression: '$.a' }, { idSource: 'header', idExpression: 'x-id' }])
  })

  it('labels unnamed matchers by position', () => {
    expect(kind.label(rule('a', 'key', null), 2)).toBe('#3')
    expect(kind.label(rule('a', 'key', null, 'byKey'), 2)).toBe('byKey')
  })

  it('builds the preview candidate for its type', () => {
    expect(kind.candidate([rule('id:7', 'value', '$.a', null, 7)])).toEqual({
      entities: { fixture: [{ id: 7, messageType: null, idSource: 'value', idExpression: '$.a' }] },
    })
  })

  it.each([
    ['an expression is required for value', [rule('a', 'value', '  ')], 'a', 'expression'],
    ['an expression is required for header', [rule('a', 'header', null)], 'a', 'expression'],
    ['an exact duplicate is never reached', [rule('a', 'value', '$.x'), rule('b', 'value', ' $.x ')], 'b', 'expression'],
    ['the key twice is a duplicate', [rule('a', 'key', null), rule('b', 'key', null)], 'b', 'expression'],
  ])('%s', (_name, rules, key, field) => {
    const issues = issuesFor(kind.validate(rules), key)
    expect(issues.some(i => i.field === field && i.severity === 'error')).toBe(true)
  })

  it('names the first rule in the duplicate message', () => {
    const issues = kind.validate([rule('a', 'value', '$.x'), rule('b', 'value', '$.x')])
    expect(issuesFor(issues, 'b')[0].message).toBe('never reached: same as #1')
  })

  it('marks Jayway expressions beyond simple paths as sampled for conflicts', () => {
    const issues = issuesFor(kind.validate([rule('a', 'value', '$..fixtureId')]), 'a')
    expect(issues).toEqual([{ key: 'a', field: 'expression', severity: 'warning',
      message: 'checked for conflicts on a sample of messages at ingest (1 in joxette.index.conflict-sample-every)' }])
  })

  it('refuses more than 32 matchers', () => {
    const many = Array.from({ length: 33 }, (_, i) => rule(`k${i}`, 'value', `$.f${i}`))
    expect(kind.validate(many).some(i => i.field === 'list')).toBe(true)
  })
})

describe('labelFrom firstKey', () => {
  it('needs no expression', () => {
    const r = { ...rule('a', 'value', null), labelFrom: 'firstKey' as const }
    expect(issuesFor(kind.validate([r]), 'a')).toEqual([])
  })

  it('sends a null expression for source key', () => {
    expect(kind.toEntries([rule('a', 'key', 'junk')])).toEqual([{ idSource: 'key', idExpression: null }])
    expect(kind.candidate([rule('a', 'key', 'junk')]).entities?.fixture[0].idExpression).toBeNull()
  })
})

describe('matcherFieldPath', () => {
  it('uses the backend field names', () => {
    expect(matcherFieldPath('fixture', 1, 'expression')).toBe('entities.fixture[1].idExpression')
    expect(matcherFieldPath('fixture', 0, 'name')).toBe('entities.fixture[0].messageType')
  })
})
