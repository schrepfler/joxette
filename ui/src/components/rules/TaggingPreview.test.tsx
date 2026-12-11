import { describe, expect, it } from 'vitest'
import type { PreviewMessageResult, PreviewResponseBody, PreviewSuggestion } from '../../api/ruleEditor'
import { newDraft, type DraftRule } from '../../lib/ruleDraft'
import {
  taggingLanes, taggingPick, taggingRuleFromSuggestion, taggingSaveSummary, taggingStats, taggingSummary, taggingVerdict, taggingViews,
} from './TaggingPreview'
import { mergeFieldPaths } from './editorSources'

const msg = (offset: number, stored: string | null, draft: string | null, ordinal: number | null,
  extra: Partial<PreviewMessageResult> = {}): PreviewMessageResult => ({
  partition: 0, offset, timestamp: '2026-12-07T10:00:00Z', entities: {}, matched: {}, fields: {}, skipped: [], conflicts: [],
  indexFailed: false, winners: {}, stored: { messageType: stored, entities: null }, storedIn: null, messageType: draft,
  messageTypeOrdinal: ordinal, fieldIssues: {}, ...extra,
})
const resp = (messages: PreviewMessageResult[], extra: Partial<PreviewResponseBody> = {}): PreviewResponseBody => ({
  stamp: null, messages, matcherHits: [], fieldSkips: {}, truncated: false, truncatedReason: null, indexEnabled: false,
  currentPlanUsable: true, conflictCheck: 'all', warnings: [], windowTotal: null, sampleId: null, sampledFrom: 'general', sampledAt: null,
  compare: null, suggestions: [], suggestionsTruncated: false, suggestionsCapped: false, typeHits: [{ ordinal: 0, hits: 2 }], ...extra,
})
const r = resp([msg(1, 'marketSet', 'marketSet', 0), msg(2, 'x', 'resultSet', 0), msg(3, null, null, null)])
const rule = (key: string, labelFrom: DraftRule['labelFrom']): DraftRule => ({ key, name: null, labelFrom, source: 'value', expression: null, origin: 'added' })

describe('TaggingPreview model', () => {
  it('summarises the draft types and what would change', () => {
    const views = taggingViews(r)
    expect(views.map(v => v.changed)).toEqual([false, true, false])
    expect(taggingSummary(views, true)).toBe('2 types found · 1 messages without a type · 1 would change type')
  })

  it('lists the labels each rule produced, or that it was never reached', () => {
    const { stats } = taggingStats(r, newDraft('v', [rule('a', 'firstKey'), rule('b', 'value')]))
    expect(stats.get('a')).toBe('marketSet · resultSet · 2 of 3')
    expect(stats.get('b')).toBe('never reached in the preview')
  })

  it('lanes per draft type, misses in their own lane', () => {
    const lanes = taggingLanes('feed', taggingViews(r))
    expect(lanes.map(l => [l.key, l.total])).toEqual([['(no type)', 1], ['marketSet', 1], ['resultSet', 1]])
  })

  it('orders each lane\'s events by time (a newest-first sample still clicks on the canvas)', () => {
    const at = (offset: number, second: number) => msg(offset, 'm', 'marketSet', 0, { timestamp: `2026-12-07T10:00:0${second}Z` })
    const lanes = taggingLanes('feed', taggingViews(resp([at(3, 3), at(1, 1), at(2, 2)])))
    expect(lanes[0].events.map(e => e.offset)).toEqual([1, 2, 3])
  })

  it('verdict and save summary', () => {
    expect(taggingVerdict(taggingViews(r)[1])).toEqual(['type resultSet · stored x (would change)'])
    expect(mergeFieldPaths([['$.value.a', '$.value.b'], undefined, ['$.value.b', '$.value.c']])).toEqual(['$.value.a', '$.value.b', '$.value.c'])
    expect(taggingSaveSummary({ topic: 'feed', resp: r, count: 2 }).lines).toEqual([
      'They apply to messages recorded from now on: new general rows (and new entity rows whose matcher is unnamed) get the new labels. Stored rows keep theirs.',
      '1 of the 3 previewed messages would get another message type than the stored one',
      '1 message stays without a type',
    ])
  })

  it('pluralises the save summary counts', () => {
    const one = resp([msg(1, 'x', 'resultSet', 0)])
    expect(taggingSaveSummary({ topic: 'feed', resp: one, count: 1 }).lines.slice(1)).toEqual([
      '1 of the 1 previewed message would get another message type than the stored one',
      '0 messages stay without a type',
    ])
    const two = resp([msg(1, null, null, null), msg(2, null, null, null)], { truncated: true })
    expect(taggingSaveSummary({ topic: 'feed', resp: two, count: 1 }).lines.slice(1)).toEqual([
      '0 of the 2 evaluated messages would get another message type than the stored one',
      '2 messages stay without a type',
    ])
  })
})

describe('TaggingPreview: entity_only topics', () => {
  // An entity row's message_type is its matcher's name when the matcher has one: not comparable with a tagging label.
  const e = resp([msg(1, 'fixtureMatcher', 'marketSet', 0, { storedIn: 'fixture' }), msg(2, null, null, null, { storedIn: 'fixture' })],
    { sampledFrom: 'entity' })

  it('does not count entity-sourced stored types as changes', () => {
    const views = taggingViews(e)
    expect(views.map(v => [v.compared, v.changed])).toEqual([[false, false], [false, false]])
    expect(taggingSummary(views, views.some(v => v.compared))).toBe('1 types found · 1 messages without a type')
    expect(taggingVerdict(views[0])).toEqual(['type marketSet · stored fixtureMatcher (an entity row: may be its matcher\'s name)'])
  })

  it('says why the save summary has no change count', () => {
    expect(taggingSaveSummary({ topic: 'feed', resp: e, count: 1 }).lines).toEqual([
      'They apply to messages recorded from now on: new general rows (and new entity rows whose matcher is unnamed) get the new labels. Stored rows keep theirs.',
      'Stored types not compared: this topic records entity_only, and an entity row\'s type can be its matcher\'s name',
      '1 message stays without a type',
    ])
  })
})

describe('TaggingPreview: lanes and rules', () => {
  it('keeps 12 type lanes, folds the rest into other, and keeps the no-type lane', () => {
    const many = resp([
      ...Array.from({ length: 14 }, (_, i) => msg(i, null, `t${String(i).padStart(2, '0')}`, 0)),
      msg(99, null, null, null),
    ])
    const lanes = taggingLanes('feed', taggingViews(many))
    expect(lanes.filter(l => !l.isOther && l.key !== '(no type)')).toHaveLength(12)
    expect(lanes.at(-1)).toMatchObject({ isOther: true, total: 2, otherValues: 2, label: 'other (2 types)' })
    expect(lanes.some(l => l.key === '(no type)')).toBe(true)
  })

  it('a truncated preview says evaluated', () => {
    expect(taggingSaveSummary({ topic: 'feed', resp: { ...r, truncated: true }, count: 1 }).lines[1])
      .toBe('1 of the 3 evaluated messages would get another message type than the stored one')
    expect(taggingSaveSummary({ topic: 'feed', resp: null, count: 1 })).toMatchObject({ title: 'Save 1 tagging rule for feed?' })
  })

  it.each([
    ['a value discriminator labels from that value', { source: 'header', expression: '__TypeId__', labelFrom: 'value' },
      { name: null, labelFrom: 'value', source: 'header', expression: '__TypeId__' }],
    ['a firstKey discriminator reads the value without an expression', { source: 'value', expression: null, labelFrom: 'firstKey' },
      { name: null, labelFrom: 'firstKey', source: 'value', expression: null }],
    ['the key labels from the key', { source: 'key', expression: null, labelFrom: 'value' },
      { name: null, labelFrom: 'value', source: 'key', expression: null }],
  ] as const)('%s', (_n, s, expected) => {
    const suggestion: PreviewSuggestion = { group: '(all)', groupSize: 10, present: 10, distinct: 3, agreesWith: null, nameHint: false,
      purity: null, entropy: 0.9, ...s }
    expect(taggingRuleFromSuggestion(suggestion)).toEqual(expected)
  })

  it('a picked field becomes a rule labelled from its value', () => {
    expect(taggingPick({ name: null, source: 'value', expression: '$.type' }))
      .toEqual({ name: null, labelFrom: 'value', source: 'value', expression: '$.type' })
    expect(taggingPick({ name: null, source: 'header', expression: 'x-type' }))
      .toEqual({ name: null, labelFrom: 'value', source: 'header', expression: 'x-type' })
  })
})
